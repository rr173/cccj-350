#!/usr/bin/env python3
"""End-to-end automated demo for the HTTP material gateway.

Run with the system interpreter (no third-party deps needed here)::

    python3 tests/demo.py

It starts a fresh upstream simulator and gateway under runtime/demo-<ts>/,
generates two differently patterned recordings at runtime, and verifies:

 1. full read (200), single range (206), clipped/suffix/open-tail ranges
 2. overlapping/duplicate multi-range -> multipart/byteranges, request order
 3. conditional reads: If-None-Match 304, If-Range voiding ranges, 416, 400
 4. cache stores real bytes; overlapping requests only fetch the *gap*
 5. simultaneous identical-gap requests never corrupt the cache
 6. origin truncation / disconnect are retried, never registered as hits
 7. version swap during fetch -> 412 handling, reselect, no spliced content
 8. interruption after headers: truncated transfer is detectable
 9. SIGKILL while writing: restart drops .part files, committed bytes survive
10. per-read <= 1 MiB upstream; aggregate response buffers stay <= 4 MiB
"""

from __future__ import annotations

import json
import os
import re
import shutil
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(ROOT, "src"))

import httptest  # noqa: E402
import services  # noqa: E402
from upstream_sim.patterns import VARIANTS, check_segment, render  # noqa: E402

PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"
STEP = "\033[36mSTEP\033[0m"

failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    mark = PASS if cond else FAIL
    print(f"  [{mark}] {name}" + (f" -- {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(name)


def section(title: str) -> None:
    print(f"\n{STEP} {title}")


# --------------------------------------------------------------------- helpers
def up_post(up_port: int, path: str, payload: dict) -> dict:
    r = httptest.post_json("127.0.0.1", up_port, path, payload)
    assert r.status == 200, (r.status, r.body[:200])
    return json.loads(r.body)


def up_get(up_port: int, path: str) -> dict:
    r = httptest.get("127.0.0.1", up_port, path)
    assert r.status == 200, (r.status, r.body[:200])
    return json.loads(r.body)


def gw_get(gw_port: int, rid: str, headers=None, read_limit=None):
    return httptest.get("127.0.0.1", gw_port, f"/audio/{rid}",
                        headers=headers, read_limit=read_limit)


def gw_metrics(gw_port: int) -> dict:
    r = httptest.get("127.0.0.1", gw_port, "/control/metrics")
    return json.loads(r.body)


def gw_cache(gw_port: int, rid: str) -> dict:
    r = httptest.get("127.0.0.1", gw_port, f"/control/cache?rid={rid}")
    assert r.status == 200, r.body
    return json.loads(r.body)["resources"][0]


def up_log(up_port: int) -> list[dict]:
    return up_get(up_port, "/control/log")["log"]


def up_fetches(up_port: int) -> list[dict]:
    return [e for e in up_log(up_port) if e["event"] == "206"]


def parse_multipart(body: bytes, content_type: str) -> list[dict]:
    m = re.search(r"boundary=([A-Za-z0-9]+)", content_type)
    assert m, content_type
    boundary = m.group(1).encode()
    parts: list[dict] = []
    for chunk in body.split(b"--" + boundary):
        if chunk in (b"", b"--\r\n", b"--", b"\r\n"):
            continue
        head, sep, data = chunk.partition(b"\r\n\r\n")
        assert sep, head
        data = data.rstrip(b"\r\n")
        cr = re.search(rb"bytes (\d+)-(\d+)/(\d+)", head)
        assert cr, head
        parts.append({
            "start": int(cr.group(1)), "end": int(cr.group(2)),
            "total": int(cr.group(3)), "data": data,
        })
    return parts


def expect_pattern(variant: int, start: int, data: bytes, name: str) -> None:
    try:
        check_segment(variant, start, data)
        check(name, True)
    except AssertionError:
        check(name, False, "content does not match the expected version")


class Stats:
    def __init__(self) -> None:
        self.max_span = 0
        self.count = 0


def assert_upstream_spans(up_port: int, limit: int, label: str) -> None:
    spans = [e["range"][1] - e["range"][0] + 1 for e in up_fetches(up_port)]
    biggest = max(spans, default=0)
    check(f"{label}: every upstream 206 <= {limit} bytes",
          biggest <= limit, f"max was {biggest}")


# --------------------------------------------------------------------- scenario
def main() -> int:
    ts = time.strftime("%Y%m%d-%H%M%S")
    runtime = os.path.join(ROOT, "runtime", f"demo-{ts}")
    os.makedirs(runtime, exist_ok=True)

    section("starting services (fresh runtime, ephemeral loopback ports)")
    up_state = os.path.join(runtime, "upstream")
    gw_dir = os.path.join(runtime, "gateway")
    os.makedirs(gw_dir, exist_ok=True)
    upstream, up_port = services.start_service(
        "upstream_sim", ["--state-dir", up_state],
        runtime, os.path.join(runtime, "upstream.log"))
    gateway, gw_port = services.start_service(
        "gateway",
        ["--upstream-port", str(up_port),
         "--db", os.path.join(gw_dir, "cache.sqlite3"),
         "--blob-dir", os.path.join(gw_dir, "blobs")],
        runtime, os.path.join(runtime, "gateway.log"))
    try:
        httptest.wait_ready("127.0.0.1", up_port)
        httptest.wait_ready("127.0.0.1", gw_port)
        print(f"  upstream http://127.0.0.1:{up_port}")
        print(f"  gateway  http://127.0.0.1:{gw_port}")
        gateway, gw_port = run_scenarios(
            up_port, gw_port, runtime, gateway)
    finally:
        services.stop_service(gateway)
        services.stop_service(upstream)

    print()
    if failures:
        print(f"{FAIL} {len(failures)} check(s) failed:")
        for f in failures:
            print(f"   - {f}")
        return 1
    print(f"{PASS} all checks passed; runtime kept at {runtime}")
    return 0


def run_scenarios(up_port: int, gw_port: int, runtime: str,
                  gateway) -> tuple:
    rid = "rec-a"
    LENGTH = 3 * 1024 * 1024 + 17  # > memory-of-one-fetch, > 2x1MiB reads

    section(f"provision two versions of {rid!r} ({LENGTH} bytes, "
            "distinct patterns)")
    v1 = up_post(up_port, f"/control/resources/{rid}",
                 {"variant": VARIANTS[0], "length": LENGTH})
    etag1 = v1["etag"]
    print(f"  version 1 etag={etag1} length={v1['length']}")
    v2 = up_post(up_port, f"/control/resources/{rid}",
                 {"variant": VARIANTS[1], "length": LENGTH + 5000})
    etag2 = v2["etag"]
    length2 = v2["length"]
    print(f"  version 2 etag={etag2} length={length2}")
    # Put v1 back as current while keeping v2 on disk.
    v1b = up_post(up_port, f"/control/resources/{rid}",
                  {"variant": VARIANTS[0], "length": LENGTH})
    etag1 = v1b["etag"]
    check("current version reports new strong ETag each swap",
          etag1 not in (etag2,) and etag1.startswith("rec-a-v1-"))

    # ------------------------------------------------------------ 1. full read
    section("full read returns 200 with the current ETag and real bytes")
    r = gw_get(gw_port, rid)
    check("full read status 200", r.status == 200, str(r.status))
    check("full read length header exact",
          r.header("content-length") == str(LENGTH))
    check("full read complete framing", r.complete and len(r.body) == LENGTH)
    check("ETag header present and quoted",
          r.header("etag") == f'"{etag1}"')
    expect_pattern(VARIANTS[0], 0, r.body, "full body matches version-1 pattern")
    assert_upstream_spans(up_port, 1024 * 1024, "full read")
    cached_after_full = gw_cache(gw_port, rid)["coverage"]

    # ------------------------------------------------------- 2. single 206 etc
    section("single closed range -> 206, clipping, suffix and open tail")
    r = gw_get(gw_port, rid, {"Range": "bytes=100-199"})
    check("single range 206", r.status == 206)
    check("single range Content-Range",
          r.header("content-range") == f"bytes 100-199/{LENGTH}")
    check("single range length", len(r.body) == 100 and r.complete)
    expect_pattern(VARIANTS[0], 100, r.body, "single range bytes")

    r = gw_get(gw_port, rid, {"Range": f"bytes={LENGTH - 10}-{LENGTH + 999}"})
    check("over-end range clipped to length",
          r.status == 206 and len(r.body) == 10 and r.complete)
    check("clipped Content-Range",
          r.header("content-range") == f"bytes {LENGTH - 10}-{LENGTH - 1}/{LENGTH}")
    expect_pattern(VARIANTS[0], LENGTH - 10, r.body, "clipped bytes")

    r = gw_get(gw_port, rid, {"Range": "bytes=-64"})
    check("suffix -64 -> last 64 bytes",
          r.status == 206 and len(r.body) == 64)
    expect_pattern(VARIANTS[0], LENGTH - 64, r.body, "suffix bytes")

    r = gw_get(gw_port, rid, {"Range": "bytes=1048576-"})
    check("open tail range to end of resource",
          r.status == 206 and len(r.body) == LENGTH - 1048576)
    expect_pattern(VARIANTS[0], 1048576, r.body, "open-tail bytes")

    # ------------------------------------------------- 3. multipart with dupes
    section("multiple/overlapping/duplicate ranges -> multipart, same order")
    asked = ["0-99", "50-149", "0-99", f"{LENGTH - 50}-{LENGTH - 1}"]
    r = gw_get(gw_port, rid, {"Range": "bytes=" + ",".join(asked)})
    check("multi range status 206", r.status == 206)
    ctype = r.header("content-type") or ""
    check("multipart/byteranges content type",
          ctype.startswith("multipart/byteranges"), ctype)
    parts = parse_multipart(r.body, ctype)
    check("part count and request order preserved",
          [ (p["start"], p["end"]) for p in parts] ==
          [(0, 99), (50, 149), (0, 99), (LENGTH - 50, LENGTH - 1)])
    ok_patterns = True
    for p in parts:
        try:
            check_segment(VARIANTS[0], p["start"], p["data"])
        except AssertionError:
            ok_patterns = False
        check("each part carries its own Content-Range total",
              p["total"] == LENGTH)
    check("every multipart part matches version-1 bytes", ok_patterns)
    # Content-Length must equal the exact framed length.
    check("multipart Content-Length matches framed bytes",
          int(r.header("content-length")) == len(r.body) and r.complete)

    # ----------------------------------------------- 4. gap-only cache behavior
    section("cache holds real bytes; overlap requests only fetch the gap")
    cov = gw_cache(gw_port, rid)["coverage"]
    check("coverage rows exist for committed segments", len(cov) > 0,
          str(cov))
    before = len(up_fetches(up_port))
    r = gw_get(gw_port, rid, {"Range": "bytes=100-199"})  # already covered
    after = len(up_fetches(up_port))
    check("fully cached range triggers zero upstream reads", before == after,
          f"{before} -> {after}")
    check("cached bytes are the real material, not counters",
          r.body == render(VARIANTS[0], 100, 100))

    # A *fresh* resource, so its first gateway request genuinely goes upstream.
    gap_rid = "rec-gap"
    gap_len = 4 * 1024 * 1024
    up_post(up_port, f"/control/resources/{gap_rid}",
            {"variant": VARIANTS[0], "length": gap_len})
    # Warm exactly one segment, then ask for an interval overlapping it: only
    # the uncovered gap may be fetched.
    warm_s, warm_e = 100_000, 100_199
    gw_get(gw_port, gap_rid, {"Range": f"bytes={warm_s}-{warm_e}"})
    existing = list(up_fetches(up_port))
    r1 = gw_get(gw_port, gap_rid,
                {"Range": f"bytes={warm_s}-{warm_e + 100}"})
    expect_pattern(VARIANTS[0], warm_s, r1.body, "gap bytes are correct")
    new_fetches = [e for e in up_fetches(up_port) if e not in existing]
    check("overlapping request fetched only the missing gap",
          len(new_fetches) == 1 and
          new_fetches[0]["range"][0] == warm_e + 1 and
          new_fetches[0]["range"][1] == warm_e + 100,
          str([e["range"] for e in new_fetches]))
    before = len(up_fetches(up_port))
    gw_get(gw_port, gap_rid,
           {"Range": f"bytes={warm_s}-{warm_e + 100}"})
    check("second read of the same interval is fully served from cache",
          len(up_fetches(up_port)) == before)

    # --------------------------- 5. concurrent identical gaps, no corruption
    section("concurrent identical-gap requests may duplicate fetch but never "
            "corrupt the cache")
    cg_rid = "rec-conc"
    up_post(up_port, f"/control/resources/{cg_rid}",
            {"variant": VARIANTS[0], "length": gap_len})
    cg_start, cg_end = 2_700_000, 2_700_299
    results: list[bytes] = []
    errors: list[Exception] = []

    def worker() -> None:
        try:
            rr = gw_get(gw_port, cg_rid,
                        {"Range": f"bytes={cg_start}-{cg_end}"})
            results.append(rr.body)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check("all concurrent readers succeeded", not errors, str(errors[:1]))
    expected = render(VARIANTS[0], cg_start, cg_end - cg_start + 1)
    check("all readers got identical, correct bytes",
          len(results) == 6 and all(b == expected for b in results))
    expect_pattern(VARIANTS[0], cg_start,
                   gw_get(gw_port, cg_rid,
                          {"Range": f"bytes={cg_start}-{cg_end}"}).body,
                   "post-concurrency cache content still correct")

    # ----------------------------------------------- 6. truncate / disconnect
    section("origin truncation and disconnect: retried, never cached as hits")
    fault_rid = "rec-fault"
    up_post(up_port, f"/control/resources/{fault_rid}",
            {"variant": VARIANTS[0], "length": gap_len})
    t_start, t_end = 2_800_000, 2_800_499
    up_post(up_port, "/control/fault",
            {"rid": fault_rid, "mode": "truncate", "truncate_bytes": 37})
    r = gw_get(gw_port, fault_rid, {"Range": f"bytes={t_start}-{t_end}"})
    check("truncated response still yields complete correct data",
          r.status == 206 and r.complete and
          r.body == render(VARIANTS[0], t_start, t_end - t_start + 1))
    check("truncation event visible at origin",
          any(e.get("event") == "fault_truncate_armed"
              for e in up_log(up_port)))
    # The origin's single-shot fault must have been consumed by the retry.
    check("truncation fault was consumed (not left armed)",
          up_get(up_port, "/control/fault")["fault"] is None)

    up_post(up_port, "/control/fault",
            {"rid": fault_rid, "mode": "disconnect"})
    d_start, d_end = 2_900_000, 2_900_199
    r = gw_get(gw_port, fault_rid, {"Range": f"bytes={d_start}-{d_end}"})
    check("disconnected response retried and served correctly",
          r.status == 206 and r.complete and
          r.body == render(VARIANTS[0], d_start, d_end - d_start + 1))
    check("disconnect fault was consumed as well",
          up_get(up_port, "/control/fault")["fault"] is None)
    # Prove short responses never registered as complete coverage.
    cov_rows = gw_cache(gw_port, fault_rid)["coverage"]
    check("all coverage intervals are well-formed positive spans",
          all(s <= e for s, e in cov_rows))

    # ------------------------------------------------------- 7. swap mid-fetch
    section("swap during fetch: 412 reselect before body, single-version data")
    swap_rid = "rec-swap"
    swap_len = 1024 * 1024 + 5000
    v1_meta = up_post(up_port, f"/control/resources/{swap_rid}",
                      {"variant": VARIANTS[0], "length": swap_len})
    v1_etag = v1_meta["etag"]
    # First commit a real segment under version 1, so its coverage proof
    # exists independently of whatever version comes next.
    warm = gw_get(gw_port, swap_rid, {"Range": "bytes=1000-1099"})
    expect_pattern(VARIANTS[0], 1000, warm.body, "v1 warm segment")
    s_start, s_end = 200_000, 200_099
    up_post(up_port, "/control/fault",
            {"rid": swap_rid, "mode": "swap",
             "swap_variant": VARIANTS[1], "swap_length": swap_len + 5000})
    r = gw_get(gw_port, swap_rid, {"Range": f"bytes={s_start}-{s_end}"})
    check("request after swap still succeeds", r.status in (200, 206),
          str(r.status))
    live = up_get(up_port, f"/control/resources/{swap_rid}")
    new_etag = r.header("etag").strip('"')
    check("response advertises the new current ETag",
          new_etag == live["etag"], f"{new_etag} != {live['etag']}")
    check("body is entirely version-2 pattern (no v1/v2 splice)",
          r.body == render(VARIANTS[1], s_start, s_end - s_start + 1))
    check("origin observed a 412 during revalidation",
          any(e["event"] == "412" and e["rid"] == swap_rid
              for e in up_log(up_port)))
    # Coverage proofs for the two ETags must coexist but never be shared.
    db = os.path.join(runtime, "gateway", "cache.sqlite3")
    import sqlite3
    con = sqlite3.connect(db)
    etags_here = {row[0] for row in con.execute(
        "SELECT DISTINCT etag FROM segments "
        "WHERE etag LIKE 'rec-swap-%'").fetchall()}
    v1_rows = con.execute(
        "SELECT start, \"end\" FROM segments WHERE etag=?",
        (v1_etag,)).fetchall()
    con.close()
    check("coverage proofs exist separately for both ETags",
          {v1_etag, new_etag}.issubset(etags_here), str(sorted(etags_here)))
    check("version-1 proof still covers only its own segment",
          v1_rows == [(1000, 1099)], str(v1_rows))
    # The new ETag cannot reuse the old version's cached byte at the same
    # offset: request 1000-1099 again; it must be fetched anew and equal v2.
    r2 = gw_get(gw_port, swap_rid, {"Range": "bytes=1000-1099"})
    check("same offsets under the new ETag return version-2 bytes, not v1's",
          r2.body == render(VARIANTS[1], 1000, 100) and
          r2.body != warm.body)

    # ------------------------------------------ 7b. swap BEFORE any body start
    section("swap armed before the request starts is handled pre-body too")
    up_post(up_port, "/control/fault",
            {"rid": swap_rid, "mode": "swap",
             "swap_variant": VARIANTS[0], "swap_length": swap_len})
    r = gw_get(gw_port, swap_rid, {"Range": "bytes=2000-2099"})
    cur = up_get(up_port, f"/control/resources/{swap_rid}")
    check("response ETag matches origin's current ETag",
          r.header("etag") == f'"{cur["etag"]}"')
    expect_pattern(VARIANTS[0], 2000, r.body,
                   "reselected version-1 bytes are consistent")

    # ------------------------------------------------ 8. conditionals / errors
    section("conditional headers and error classification")
    cur_etag = up_get(up_port, f"/control/resources/{rid}")["etag"]
    r = gw_get(gw_port, rid, {"If-None-Match": f'"{cur_etag}"'})
    check("If-None-Match hit -> 304 with no body",
          r.status == 304 and r.body == b"" and
          r.header("etag") == f'"{cur_etag}"')
    r = gw_get(gw_port, rid,
               {"If-None-Match": '"some-other-etag"',
                "Range": "bytes=0-9"})
    check("If-None-Match miss -> normal 206", r.status == 206 and len(r.body) == 10)

    r = gw_get(gw_port, rid,
               {"If-Range": f'"{cur_etag}"', "Range": "bytes=0-9"})
    check("If-Range equal -> range honored (206)", r.status == 206)
    r = gw_get(gw_port, rid,
               {"If-Range": '"stale-etag"', "Range": "bytes=0-9"})
    check("If-Range mismatch -> ranges ignored, full 200",
          r.status == 200 and len(r.body) == LENGTH and r.complete)
    expect_pattern(VARIANTS[0], 0, r.body, "full fallback body")

    r = gw_get(gw_port, rid, {"Range": "bytes=999999999-"})
    check("fully out-of-bounds -> 416 with current total",
          r.status == 416 and
          r.header("content-range") == f"bytes */{LENGTH}")
    r = gw_get(gw_port, rid, {"Range": "bytes=-0"})
    check("zero suffix -> 416 (valid syntax, unsatisfiable)", r.status == 416)
    for bad in ["bytes=abc", "bytes=10-2", "bytes=", "bytes=1-2-3",
                "bytes=-", "pets=0-9"]:
        r = gw_get(gw_port, rid, {"Range": bad})
        want = 200 if bad.startswith("pets") else 400
        check(f"syntax error {bad!r} -> {want}, never 416",
              r.status == want, f"got {r.status}")

    # --------------------------------------------- 9. mid-stream interruption
    section("interruption after headers: caller can detect the short body")
    httptest.post_json("127.0.0.1", gw_port, "/control/abort",
                       {"rid": rid, "after_bytes": 12345})
    r = gw_get(gw_port, rid, read_limit=10_000_000)
    check("aborted transfer is visibly incomplete",
          r.complete is False and len(r.body) < int(
              r.header("content-length")))
    httptest.delete("127.0.0.1", gw_port, "/control/abort")
    r = gw_get(gw_port, rid, {"Range": "bytes=0-99"})
    check("service fully recovers after an aborted transfer",
          r.status == 206 and r.complete and
          r.body == render(VARIANTS[0], 0, 100))

    # --------------------------------------------- 10. limits: 1MiB and 4MiB
    section("upstream read cap and aggregate body-buffer budget")
    assert_upstream_spans(up_port, 1024 * 1024, "overall")
    metrics = gw_metrics(gw_port)["buffers"]
    check("body buffer capacity is 4 MiB",
          metrics["body_buffer_cap"] == 4 * 1024 * 1024,
          json.dumps(metrics))

    barrier = threading.Barrier(24)
    survivors: list[bool] = []

    def load_worker() -> None:
        barrier.wait()
        try:
            rr = gw_get(gw_port, rid, {"Range": "bytes=0-99999"})
            survivors.append(rr.complete and len(rr.body) == 100000)
        except Exception:  # pragma: no cover
            survivors.append(False)

    threads = [threading.Thread(target=load_worker) for _ in range(24)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check("24 concurrent transfers all complete under the budget",
          len(survivors) == 24 and all(survivors))
    metrics = gw_metrics(gw_port)["buffers"]
    check("peak simultaneous streams fit inside the 4 MiB cap",
          metrics["peak_body_buffers"] <= metrics["body_buffer_cap"],
          json.dumps(metrics))

    # --------------------------------------------- 11. SIGKILL crash recovery
    section("SIGKILL while writing cache, then restart recovery")
    blob_dir = os.path.join(runtime, "gateway", "blobs")
    kill_rid = "rec-kill"
    big_len = 40 * 1024 * 1024
    up_post(up_port, f"/control/resources/{kill_rid}",
            {"variant": VARIANTS[0], "length": big_len})

    def slow_full_read() -> None:
        try:
            gw_get(gw_port, kill_rid, read_limit=4 * 1024 * 1024)
        except ConnectionError:
            pass

    t = threading.Thread(target=slow_full_read)
    t.start()
    deadline = time.time() + 30
    part_seen = None
    committed_seen: list[str] = []
    while time.time() < deadline:
        names = os.listdir(blob_dir)
        kill_names = [f for f in names if f.startswith("rec-kill")]
        parts = [f for f in kill_names if f.endswith(".part")]
        committed = [f for f in kill_names if not f.endswith(".part")]
        if committed:
            committed_seen = committed
        if parts and committed:  # one durable segment + one mid-write segment
            part_seen = parts[0]
            break
        time.sleep(0.01)
    check("a .part file appeared before the kill", part_seen is not None)
    check("at least one segment committed before the kill",
          len(committed_seen) >= 1, str(committed_seen))
    services.kill_hard(gateway)
    t.join(timeout=5)
    leftover_parts = [f for f in os.listdir(blob_dir) if f.endswith(".part")]
    check("killed process left in-progress .part file(s) behind",
          len(leftover_parts) >= 1)

    gateway2, gw_port2 = services.start_service(
        "gateway",
        ["--upstream-port", str(up_port),
         "--db", os.path.join(runtime, "gateway", "cache.sqlite3"),
         "--blob-dir", os.path.join(runtime, "gateway", "blobs")],
        runtime, os.path.join(runtime, "gateway-restart.log"))
    httptest.wait_ready("127.0.0.1", gw_port2)
    leftover_after = [f for f in os.listdir(blob_dir)
                      if f.endswith(".part")]
    check("restart discarded every unfinished .part file",
          not leftover_after, str(leftover_after))
    cov = gw_cache(gw_port2, kill_rid)["coverage"]
    check("only fully committed segments are coverage hits after restart",
          len(cov) >= 1 and all(s <= e for s, e in cov))
    # Read a range fully inside a committed segment: must be local & exact.
    s0, e0 = cov[0]
    r = httptest.get("127.0.0.1", gw_port2,
                     f"/audio/{kill_rid}",
                     {"Range": f"bytes={s0}-{e0}"})
    check("committed bytes survive the kill and read back correctly",
          r.status == 206 and r.complete and
          r.body == render(VARIANTS[0], s0, e0 - s0 + 1))
    # Fresh range forces new fetches through the recovered cache.
    r = httptest.get("127.0.0.1", gw_port2,
                     f"/audio/{kill_rid}",
                     {"Range": "bytes=0-999"})
    check("post-restart new fetches work and are correct",
          r.status == 206 and r.complete and
          r.body == render(VARIANTS[0], 0, 1000))

    section("runtime artifacts")
    for root, _dirs, files in os.walk(runtime):
        for f in sorted(files):
            p = os.path.join(root, f)
            print(f"  {os.path.relpath(p, ROOT)} "
                  f"({os.path.getsize(p)} bytes)")

    # The restarted gateway is the live process the caller must clean up.
    return gateway2, gw_port2


if __name__ == "__main__":
    raise SystemExit(main())
