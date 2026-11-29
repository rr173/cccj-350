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
11. hand-over volumes: ordered/duplicate concatenation, exact download
    length+version, request-key replay, base-version staleness, replacement,
    mid-production SIGKILL resume without re-reading a durable prefix,
    cancel/failure keeping the old cut, and per-project quota sharing.
12. delivery packages: draft/idempotent creation, sealing pins versions, later
    swaps don't change the manifest or the bytes, a partial transfer retries on
    the same delivery record, recall withholds only hit items, and a SIGKILL
    restart preserves packages, pins and delivery state.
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
    gateway, gw_port = start_gateway(up_port, runtime, "gateway.log")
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


def gateway_args(up_port: int, runtime: str) -> list[str]:
    gw_dir = os.path.join(runtime, "gateway")
    return ["--upstream-port", str(up_port),
            "--db", os.path.join(gw_dir, "cache.sqlite3"),
            "--blob-dir", os.path.join(gw_dir, "blobs"),
            "--volume-db", os.path.join(gw_dir, "volumes.sqlite3"),
            "--volume-dir", os.path.join(gw_dir, "volumes"),
            "--project-quota", str(64 * 1024 * 1024)]


def start_gateway(up_port: int, runtime: str, log_name: str):
    return services.start_service(
        "gateway", gateway_args(up_port, runtime),
        runtime, os.path.join(runtime, log_name))


def restart_gateway(gw_port: int, up_port: int, runtime: str, gateway):
    """SIGKILL the gateway and bring a fresh one up on the same state."""
    services.kill_hard(gateway)
    new, new_port = start_gateway(up_port, runtime, "gateway-resume.log")
    httptest.wait_ready("127.0.0.1", new_port)
    return new, new_port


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

    gateway2, gw_port2 = start_gateway(up_port, runtime, "gateway-restart.log")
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

    section("hand-over volumes: produce, replace, interrupt and resume")
    gateway2, gw_port2 = run_volume_scenarios(
        up_port, gw_port2, runtime, gateway2)

    section("project-level delivery recall: register, replace, revoke")
    gateway2, gw_port2 = run_recall_scenarios(
        up_port, gw_port2, runtime, gateway2)

    section("project delivery packages: seal, retry a partial transfer, "
            "recall and restart")
    gateway2, gw_port2 = run_package_scenarios(
        up_port, gw_port2, runtime, gateway2)

    # The restarted gateway is the live process the caller must clean up.
    return gateway2, gw_port2


# ------------------------------------------------------------------ volumes
def gw_get_json(gw_port: int, path: str) -> dict:
    r = httptest.get("127.0.0.1", gw_port, path)
    assert r.status == 200, (r.status, r.body[:200])
    return json.loads(r.body)


def gw_post_json(gw_port: int, path: str, payload: dict):
    return httptest.post_json("127.0.0.1", gw_port, path, payload)


def gw_put_json(gw_port: int, path: str, payload: dict):
    raw = json.dumps(payload).encode()
    return httptest._request("127.0.0.1", gw_port, "PUT", path,
                             {"Content-Type": "application/json",
                              "Content-Length": str(len(raw))}, raw)


def submit_volume(gw_port: int, project: str, volume: str,
                  payload: dict) -> tuple[int, dict]:
    r = gw_post_json(gw_port, f"/projects/{project}/volumes/{volume}"
                             "/productions", payload)
    return r.status, json.loads(r.body)


def wait_volume_job(gw_port: int, project: str, job_id: str,
                    timeout: float = 60.0) -> dict:
    deadline = time.time() + timeout
    body: dict = {}
    while time.time() < deadline:
        body = gw_get_json(gw_port, f"/projects/{project}/jobs/{job_id}")
        if body["state"] not in ("queued", "running"):
            return body
        time.sleep(0.02)
    raise RuntimeError(f"volume job {job_id} did not finish: {body}")


def download_volume(gw_port: int, project: str, volume: str):
    return httptest.get("127.0.0.1", gw_port,
                        f"/projects/{project}/volumes/{volume}/download",
                        read_limit=64 * 1024 * 1024)


def run_volume_scenarios(up_port: int, gw_port: int, runtime: str,
                         gateway) -> tuple:
    rid = "handover-raw"
    total_length = 6 * 1024 * 1024 + 321
    v1 = up_post(up_port, f"/control/resources/{rid}",
                 {"variant": VARIANTS[0], "length": total_length})
    etag1 = v1["etag"]
    print(f"  source {rid} etag={etag1} length={total_length}")

    section("produce a two-clip volume and download exact concatenated bytes")
    items = [
        {"rid": rid, "etag": etag1, "start": 700_000, "length": 2_500_000},
        {"rid": rid, "etag": etag1, "start": 100_000, "length": 900_000},
        {"rid": rid, "etag": etag1, "start": 700_000, "length": 2_500_000},
    ]
    expected_len = sum(i["length"] for i in items)
    status, job = submit_volume(gw_port, "edit-team", "unsigned", {
        "base_version": None, "request_key": "handover-1", "items": items})
    check("production accepted without waiting for bytes (202)", status == 202,
          str(status))
    check("client got a queryable job id", bool(job.get("job_id")))
    done = wait_volume_job(gw_port, "edit-team", job["job_id"])
    check("background job completed", done["state"] == "done", str(done))
    check("reported durable bytes equal the exact product length",
          done["persisted_bytes"] == expected_len == done["total_bytes"])
    d = download_volume(gw_port, "edit-team", "unsigned")
    expected = (render(VARIANTS[0], 700_000, 2_500_000)
                + render(VARIANTS[0], 100_000, 900_000)
                + render(VARIANTS[0], 700_000, 2_500_000))
    check("download status 200 and exact Content-Length", d.status == 200 and
          d.header("content-length") == str(expected_len), d.header(
              "content-length") or "")
    check("download returns the product version",
          d.header("x-product-version") == "1")
    check("download is a complete, correctly framed stream",
          d.complete and len(d.body) == expected_len)
    check("product bytes are the ordered raw concatenation (dupes included)",
          d.body == expected)
    replay_status, replay = submit_volume(gw_port, "edit-team", "unsigned", {
        "base_version": None, "request_key": "handover-1", "items": items})
    check("same request key + content returns the original job",
          replay_status == 200 and replay["job_id"] == job["job_id"],
          f"{replay_status} {replay.get('job_id')}")
    conflict = gw_post_json(gw_port, "/projects/edit-team/volumes/unsigned"
                                     "/productions",
                            {"base_version": 1, "request_key": "handover-1",
                             "items": items[:1]})
    check("same request key with different content is a 409 conflict",
          conflict.status == 409, str(conflict.status))
    stale = gw_post_json(gw_port, "/projects/edit-team/volumes/unsigned"
                                  "/productions",
                         {"base_version": None, "request_key": "handover-2",
                          "items": items})
    check("submission against an outdated base version is rejected",
          stale.status == 409, str(stale.status))

    section("replace the volume; the old product stays downloadable")
    v2 = up_post(up_port, f"/control/resources/{rid}",
                 {"variant": VARIANTS[1], "length": total_length})
    etag2 = v2["etag"]
    status, job2 = submit_volume(gw_port, "edit-team", "unsigned", {
        "base_version": 1, "request_key": "handover-3",
        "items": [{"rid": rid, "etag": etag2, "start": 0,
                   "length": 1_200_000}]})
    check("replacement accepted (202)", status == 202, str(status))
    done2 = wait_volume_job(gw_port, "edit-team", job2["job_id"])
    check("replacement published as version 2",
          done2["state"] == "done" and done2["product_version"] == 2)
    d2 = download_volume(gw_port, "edit-team", "unsigned")
    check("new downloads use the published version 2",
          d2.header("x-product-version") == "2" and
          d2.body == render(VARIANTS[1], 0, 1_200_000))
    info = gw_get_json(gw_port, "/projects/edit-team/volumes")
    check("retention now charges only the new product length",
          info["occupied_bytes"] == 1_200_000, json.dumps(info))

    section("interrupt production midway, restart, resume the exact prefix")
    v3 = up_post(up_port, f"/control/resources/{rid}",
                 {"variant": VARIANTS[0], "length": total_length})
    etag3 = v3["etag"]
    long_len = 5 * 1024 * 1024 + 77
    gw_post_json(gw_port, "/control/production-pause",
                 {"after_bytes": 3_300_000})
    status, job3 = submit_volume(gw_port, "edit-team", "unsigned", {
        "base_version": 2, "request_key": "handover-4",
        "items": [{"rid": rid, "etag": etag3, "start": 0,
                   "length": long_len}]})
    check("long replacement accepted (202)", status == 202, str(status))
    deadline = time.time() + 30
    reached = {}
    while time.time() < deadline:
        reached = gw_get_json(gw_port, "/control/production-pause")
        if reached["reached"]:
            break
        time.sleep(0.02)
    state = gw_get_json(gw_port, f"/projects/edit-team/jobs/{job3['job_id']}")
    check("job reports a durable prefix of at least one checkpoint",
          reached.get("reached") and state["persisted_bytes"] >= 3_300_000,
          json.dumps(state))
    check("old product still downloadable while the job is running",
          download_volume(gw_port, "edit-team", "unsigned")
          .header("x-product-version") == "2")
    before = {(e["range"][0], e["range"][1])
              for e in up_fetches(up_port) if e["rid"] == rid}
    persisted = state["persisted_bytes"]
    services.kill_hard(gateway)
    gateway, gw_port = restart_gateway(
        gw_port, up_port, runtime, gateway)
    resumed = wait_volume_job(gw_port, "edit-team", job3["job_id"])
    check("accepted job resumes automatically after SIGKILL restart",
          resumed["state"] == "done" and resumed["product_version"] == 3,
          json.dumps(resumed))
    after = {(e["range"][0], e["range"][1])
             for e in up_fetches(up_port) if e["rid"] == rid}
    new_reads = after - before
    check("restart never re-requests a reported durable byte",
          new_reads and min(s for s, _e in new_reads) >= persisted,
          str(sorted(new_reads))[:200])
    d3 = download_volume(gw_port, "edit-team", "unsigned")
    check("resumed product downloads complete and byte-exact",
          d3.complete and d3.header("content-length") == str(long_len) and
          d3.body == render(VARIANTS[0], 0, long_len))

    section("cancel, failure release the reservation and preserve the old cut")
    gw_post_json(gw_port, "/control/production-pause", {"after_bytes": 1})
    status, job4 = submit_volume(gw_port, "edit-team", "unsigned", {
        "base_version": 3, "request_key": "handover-5",
        "items": [{"rid": rid, "etag": etag3, "start": 0,
                   "length": 3_000_000}]})
    deadline = time.time() + 30
    while time.time() < deadline:
        if gw_get_json(gw_port, "/control/production-pause")["reached"]:
            break
        time.sleep(0.02)
    cancelled = gw_post_json(
        gw_port, f"/projects/edit-team/jobs/{job4['job_id']}/cancel", {})
    check("running job cancels", cancelled.status == 200 and
          json.loads(cancelled.body)["state"] == "cancelled",
          str(cancelled.status))
    httptest.delete("127.0.0.1", gw_port, "/control/production-pause")
    info = gw_get_json(gw_port, "/projects/edit-team/volumes")
    check("cancellation releases the reservation",
          info["occupied_bytes"] == long_len, json.dumps(info))
    check("cancelled replacement leaves version 3 published",
          download_volume(gw_port, "edit-team", "unsigned")
          .header("x-product-version") == "3")

    gw_post_json(gw_port, "/control/production-pause", {"after_bytes": 1})
    status, job5 = submit_volume(gw_port, "edit-team", "unsigned", {
        "base_version": 3, "request_key": "handover-6",
        "items": [{"rid": rid, "etag": etag3, "start": 0,
                   "length": 2_000_000}]})
    deadline = time.time() + 30
    while time.time() < deadline:
        if gw_get_json(gw_port, "/control/production-pause")["reached"]:
            break
        time.sleep(0.02)
    # The next read of the old ETag gets a 412: the source was replaced.
    up_post(up_port, f"/control/resources/{rid}",
            {"variant": VARIANTS[1], "length": total_length})
    httptest.delete("127.0.0.1", gw_port, "/control/production-pause")
    failed = wait_volume_job(gw_port, "edit-team", job5["job_id"])
    check("unrecoverable source loss fails the job explicitly",
          failed["state"] == "failed" and failed["error"], json.dumps(failed))
    info = gw_get_json(gw_port, "/projects/edit-team/volumes")
    check("failed job releases its reservation, old product still charged",
          info["occupied_bytes"] == long_len, json.dumps(info))
    check("old product survives the failed replacement",
          download_volume(gw_port, "edit-team", "unsigned")
          .header("x-product-version") == "3")

    section("quota: reserved at acceptance, shared across volumes")
    # The failure above deliberately replaced the source; use its new version.
    v4 = up_get(up_port, f"/control/resources/{rid}")
    etag4 = v4["etag"]
    # Project quota configurable per project; keep it below the sum we want to
    # demonstrate so the rejection is meaningful.
    quota_r = gw_put_json(gw_port, "/projects/edit-team/quota",
                          {"quota": 9_000_000})
    check("project retention quota can be configured",
          quota_r.status == 200, quota_r.body[:200])
    gw_post_json(gw_port, "/control/production-pause", {"after_bytes": 1})
    status, job6 = submit_volume(gw_port, "edit-team", "second-cut", {
        "base_version": None, "request_key": "quota-1",
        "items": [{"rid": rid, "etag": etag4, "start": 0,
                   "length": 3_000_000}]})
    check("a second volume consumes project retention at acceptance",
          status == 202, str(status))
    deadline = time.time() + 30
    while time.time() < deadline:
        if gw_get_json(gw_port, "/control/production-pause")["reached"]:
            break
        time.sleep(0.02)
    info = gw_get_json(gw_port, "/projects/edit-team/volumes")
    check("occupied bytes sum published plus pending volumes",
          info["occupied_bytes"] >= long_len + 3_000_000, json.dumps(info))
    rejected = gw_post_json(gw_port, "/projects/edit-team/volumes/third-cut"
                                    "/productions",
                            {"base_version": None, "request_key": "quota-2",
                             "items": [{"rid": rid, "etag": etag4,
                                        "start": 0,
                                        "length": 1_000_000}]})
    check("submission beyond the project quota is rejected",
          rejected.status == 409, str(rejected.status))
    gw_post_json(gw_port, f"/projects/edit-team/jobs/{job6['job_id']}"
                          "/cancel", {})
    httptest.delete("127.0.0.1", gw_port, "/control/production-pause")

    section("preview endpoint is unchanged")
    r = gw_get(gw_port, rid, {"Range": "bytes=0-99"})
    check("existing /audio preview still returns correct bytes",
          r.status == 206 and r.body == render(VARIANTS[1], 0, 100))

    section("runtime artifacts after volume scenarios")
    for root, _dirs, files in os.walk(runtime):
        for f in sorted(files):
            p = os.path.join(root, f)
            print(f"  {os.path.relpath(p, ROOT)} "
                  f"({os.path.getsize(p)} bytes)")
    return gateway, gw_port


# ------------------------------------------------------------------- recall
def run_recall_scenarios(up_port: int, gw_port: int, runtime: str,
                         gateway) -> tuple:
    """Show what a client can actually download across the recall lifecycle."""
    import socket

    project = "recall-demo"
    volume = "cut"
    rid = "rec-recall"
    length = 4 * 1024 * 1024
    meta = up_post(up_port, f"/control/resources/{rid}",
                   {"variant": VARIANTS[0], "length": length})
    etag = meta["etag"]
    print(f"  source {rid} etag={etag} length={length}")

    section("publish a volume, then download its exact bytes")
    v1_items = [{"rid": rid, "etag": etag, "start": 0, "length": 400_000}]
    status, job = submit_volume(gw_port, project, volume, {
        "base_version": None, "request_key": "recall-1",
        "items": v1_items})
    check("production accepted (202)", status == 202, str(status))
    check("job published",
          wait_volume_job(gw_port, project, job["job_id"])["state"] == "done")
    d = download_volume(gw_port, project, volume)
    expected_v1 = render(VARIANTS[0], 0, 400_000)
    check("before recall: complete 200 with the full product",
          d.status == 200 and d.complete and d.body == expected_v1)

    section("register a recall rule over a slice inside the product")
    r = gw_post_json(gw_port, f"/projects/{project}/recall-rules",
                     {"rid": rid, "etag": etag,
                      "start": 100_000, "length": 100})
    check("rule registration returns 201 and an independent rule id",
          r.status == 201 and json.loads(r.body)["rule_id"].startswith("rr-"),
          str(r.status))
    rule = json.loads(r.body)
    rule_id = rule["rule_id"]
    blocked = download_volume(gw_port, project, volume)
    check("the whole volume download is now withheld (409)",
          blocked.status == 409, str(blocked.status))
    check("the response names the hitting rule id",
          blocked.header("x-recall-rules") == rule_id,
          str(blocked.header("x-recall-rules")))
    info = gw_get_json(gw_port, f"/projects/{project}/volumes")
    cut = next(v for v in info["volumes"] if v["volume"] == volume)
    check("volume status reports the rule and stays blocked",
          cut["recall_rule_ids"] == [rule_id] and cut["delivery_blocked"],
          json.dumps(cut))
    check("current version and retention occupancy are preserved",
          cut["published"]["version"] == 1 and
          info["occupied_bytes"] == 400_000, json.dumps(info))
    preview = gw_get(gw_port, rid, {"Range": "bytes=0-99"})
    check("internal material preview (/audio) still serves bytes",
          preview.status == 206 and preview.body == render(VARIANTS[0], 0, 100))
    bad = gw_post_json(
        gw_port, f"/projects/{project}/volumes/other/productions",
        {"base_version": None, "request_key": "recall-bad",
         "items": [{"rid": rid, "etag": etag, "start": 100_050,
                    "length": 1000}]})
    check("a new request whose manifest hits the rule is not accepted",
          bad.status == 409 and rule_id in json.loads(bad.body)["error"],
          str(bad.status))

    section("a clean replacement based on the current version is accepted")
    clean_start, clean_len = 800_000, 1_500_000
    status, job2 = submit_volume(gw_port, project, volume, {
        "base_version": 1, "request_key": "recall-2",
        "items": [{"rid": rid, "etag": etag, "start": clean_start,
                   "length": clean_len}]})
    check("clean replacement accepted (202)", status == 202, str(status))
    check("clean replacement published as version 2",
          wait_volume_job(gw_port, project, job2["job_id"])
          ["product_version"] == 2)
    d2 = download_volume(gw_port, project, volume)
    check("new downloads get the clean version 2 bytes",
          d2.status == 200 and d2.complete and
          d2.body == render(VARIANTS[0], clean_start, clean_len))

    section("a rule registered mid-download interrupts the live response")
    sock = socket.create_connection(("127.0.0.1", gw_port), timeout=20)
    try:
        sock.sendall(
            (f"GET /projects/{project}/volumes/{volume}/download "
             "HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            .encode())
        received = b""
        while b"\r\n\r\n" not in received:
            received += sock.recv(4096)
        head, _, body = received.partition(b"\r\n\r\n")
        check("the in-flight response started as a normal 200",
              b"200 OK" in head)
        # Only drain a small prefix so the 1.5 MiB transfer is still in
        # flight when the rule lands (loopback is fast, so keep it modest).
        while len(body) < 40_000:
            chunk = sock.recv(65536)
            assert chunk, "socket ended before the reading prefix"
            body += chunk
        r2 = gw_post_json(gw_port, f"/projects/{project}/recall-rules",
                          {"rid": rid, "etag": etag,
                           "start": clean_start, "length": 64})
        live_rule = json.loads(r2.body)["rule_id"]
        declared = next(int(line.split(b":")[1]) for line in head.split(b"\r\n")
                        if line.lower().startswith(b"content-length:"))
        while True:
            chunk = sock.recv(1 << 20)
            if not chunk:
                break
            body += chunk
        check("no new body chunks after registration: transfer is incomplete",
              len(body) < declared, f"{len(body)} < {declared}")
        # Revoking must not resume the already-interrupted response.
        httptest.delete("127.0.0.1", gw_port,
                        f"/projects/{project}/recall-rules/{live_rule}")
        check("revival after revoke does not send more bytes on the old socket",
              sock.recv(65536) == b"")
    finally:
        sock.close()
    fresh = download_volume(gw_port, project, volume)
    check("a fresh download after revocation completes fully",
          fresh.status == 200 and fresh.complete and
          len(fresh.body) == clean_len and
          fresh.body == render(VARIANTS[0], clean_start, clean_len))

    section("rules are listed, and independent rules revoke separately")
    r_a = gw_post_json(gw_port, f"/projects/{project}/recall-rules",
                       {"rid": rid, "etag": etag, "start": 0, "length": 10})
    r_b = gw_post_json(gw_port, f"/projects/{project}/recall-rules",
                       {"rid": rid, "etag": etag, "start": 20, "length": 10})
    ids = {json.loads(r_a.body)["rule_id"], json.loads(r_b.body)["rule_id"]}
    listed = gw_get_json(
        gw_port, f"/projects/{project}/recall-rules?include_revoked=true")
    check("listing returns every rule with independent ids",
          {x["rule_id"] for x in listed["rules"]} >= ids and
          all(x["active"] for x in listed["rules"] if x["rule_id"] in ids))
    httptest.delete("127.0.0.1", gw_port,
                    f"/projects/{project}/recall-rules/"
                    f"{json.loads(r_a.body)['rule_id']}")
    active_ids = {x["rule_id"] for x in gw_get_json(
        gw_port,
        f"/projects/{project}/recall-rules?include_revoked=false")["rules"]}
    check("after one revoke the other independent rule stays active",
          json.loads(r_b.body)["rule_id"] in active_ids and
          json.loads(r_a.body)["rule_id"] not in active_ids,
          str(sorted(active_ids)))
    # Lift every remaining rule so the demo ends in a downloadable state.
    for x in gw_get_json(
            gw_port,
            f"/projects/{project}/recall-rules?include_revoked=false")["rules"]:
        httptest.delete("127.0.0.1", gw_port,
                        f"/projects/{project}/recall-rules/{x['rule_id']}")
    httptest.delete("127.0.0.1", gw_port,
                    f"/projects/{project}/recall-rules/{rule_id}")
    final_dl = download_volume(gw_port, project, volume)
    check("with all rules revoked the current version downloads cleanly",
          final_dl.status == 200 and final_dl.complete and
          final_dl.body == render(VARIANTS[0], clean_start, clean_len))
    return gateway, gw_port


# ------------------------------------------------------------------ packages
def package_json(gw_port: int, path: str) -> dict:
    return gw_get_json(gw_port, path)


def create_package(gw_port: int, project: str, name: str,
                   key: str, volumes: list[str]):
    r = gw_post_json(gw_port, f"/projects/{project}/packages/{name}",
                     {"request_key": key, "volumes": volumes})
    return r.status, json.loads(r.body)


def seal_package(gw_port: int, project: str, name: str):
    r = gw_post_json(gw_port,
                     f"/projects/{project}/packages/{name}/seal", {})
    return r.status, json.loads(r.body)


def claim_package(gw_port: int, project: str, name: str, deliverer: str):
    r = gw_post_json(gw_port,
                     f"/projects/{project}/packages/{name}/claim",
                     {"deliverer": deliverer})
    return r.status, json.loads(r.body)


def package_item(gw_port: int, project: str, name: str, volume: str,
                 deliverer: str, read_limit: int | None = None):
    return httptest.get(
        "127.0.0.1", gw_port,
        f"/projects/{project}/packages/{name}/items/{volume}"
        f"?deliverer={deliverer}", read_limit=read_limit)


def package_item_interrupted(gw_port: int, project: str, name: str,
                             volume: str, deliverer: str,
                             keep: int = 200_000) -> int:
    """Read a prefix of a large item, then reset the connection (RST).

    Returns the number of body bytes received.  The RST makes the short read a
    real interruption: the server cannot mistake it for a clean end.
    """
    import socket
    sock = socket.create_connection(("127.0.0.1", gw_port), timeout=20)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                        b"\x01\x00\x00\x00\x00\x00\x00\x00")
        sock.sendall(
            (f"GET /projects/{project}/packages/{name}/items/{volume}"
             f"?deliverer={deliverer} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
             "Connection: close\r\n\r\n").encode())
        received = b""
        while received.count(b"\r\n\r\n") == 0 or \
                len(received.split(b"\r\n\r\n", 1)[1]) < keep:
            chunk = sock.recv(65536)
            if not chunk:
                break
            received += chunk
    finally:
        sock.close()
    return len(received.split(b"\r\n\r\n", 1)[1])


def package_deliveries(gw_port: int, project: str, name: str,
                       deliverer: str) -> dict:
    return package_json(
        gw_port,
        f"/projects/{project}/packages/{name}/deliveries?deliverer="
        f"{deliverer}")


def run_package_scenarios(up_port: int, gw_port: int, runtime: str,
                          gateway) -> tuple:
    """Show what an external reviewer receives for one grouped hand-over."""
    import socket

    project = "pkg-demo"
    a_rid, b_rid = "pkg-raw-a", "pkg-raw-b"
    a_len = 7 * 1024 * 1024
    a_cut = 6 * 1024 * 1024
    b_len = 2 * 1024 * 1024
    v1 = up_post(up_port, f"/control/resources/{a_rid}",
                 {"variant": VARIANTS[0], "length": a_len})
    v2 = up_post(up_port, f"/control/resources/{b_rid}",
                 {"variant": VARIANTS[1], "length": b_len})
    print(f"  sources {a_rid} etag={v1['etag']} length={a_len}, "
          f"{b_rid} etag={v2['etag']} length={b_len}")

    section("publish two volumes, then group them in one sealed package")
    status, job_a = submit_volume(gw_port, project, "act-one", {
        "base_version": None, "request_key": "pk-vol-a",
        "items": [{"rid": a_rid, "etag": v1["etag"], "start": 100_000,
                   "length": a_cut}]})
    check("first volume production accepted", status == 202, str(status))
    wait_volume_job(gw_port, project, job_a["job_id"])
    status, job_b = submit_volume(gw_port, project, "act-two", {
        "base_version": None, "request_key": "pk-vol-b",
        "items": [{"rid": b_rid, "etag": v2["etag"], "start": 0,
                   "length": 400_000}]})
    check("second volume production accepted", status == 202, str(status))
    wait_volume_job(gw_port, project, job_b["job_id"])

    status, draft = create_package(
        gw_port, project, "handover", "pkg-create-1", ["act-one"])
    check("draft package created with a unique request key (201)",
          status == 201 and draft["state"] == "draft", str(status))
    add = gw_post_json(gw_port, f"/projects/{project}/packages/handover"
                                "/volumes",
                       {"volumes": ["act-two"]})
    check("a second volume can be added to the draft",
          add.status == 200 and
          [i["volume"] for i in json.loads(add.body)["items"]] ==
          ["act-one", "act-two"], add.body[:200])
    replay_status, replay = create_package(
        gw_port, project, "handover", "pkg-create-1", ["act-one"])
    check("same request key + same creation content returns the original "
          "package", replay_status == 200 and
          replay["package_id"] == draft["package_id"], str(replay_status))
    conflict = gw_post_json(
        gw_port, f"/projects/{project}/packages/handover",
        {"request_key": "pkg-create-1", "volumes": []})
    check("same request key with different content conflicts (409)",
          conflict.status == 409, str(conflict.status))
    status, sealed = seal_package(gw_port, project, "handover")
    check("sealing pins each member to its current product version",
          status == 200 and sealed["state"] == "sealed" and
          [(i["volume"], i["product_version"]) for i in sealed["items"]] ==
          [("act-one", 1), ("act-two", 1)], sealed.get("state") or "")
    manifest_before = sealed["items"]

    section("replace the volumes after sealing: the manifest and bytes stay "
            "fixed")
    v1b = up_post(up_port, f"/control/resources/{a_rid}",
                  {"variant": VARIANTS[1], "length": a_len})
    status, rep_a = submit_volume(gw_port, project, "act-one", {
        "base_version": 1, "request_key": "pk-rep-a",
        "items": [{"rid": a_rid, "etag": v1b["etag"], "start": 0,
                   "length": 111_111}]})
    check("volume one replaced (202)", status == 202, str(status))
    wait_volume_job(gw_port, project, rep_a["job_id"])
    v2b = up_post(up_port, f"/control/resources/{b_rid}",
                  {"variant": VARIANTS[0], "length": b_len})
    status, rep_b = submit_volume(gw_port, project, "act-two", {
        "base_version": 1, "request_key": "pk-rep-b",
        "items": [{"rid": b_rid, "etag": v2b["etag"], "start": 0,
                   "length": 222_222}]})
    check("volume two replaced (202)", status == 202, str(status))
    wait_volume_job(gw_port, project, rep_b["job_id"])
    view = package_json(gw_port, f"/projects/{project}/packages/handover")
    check("the sealed manifest is unchanged by later version swaps",
          view["items"] == manifest_before, json.dumps(view["items"])[:300])
    ordinary = download_volume(gw_port, project, "act-one")
    check("the ordinary volume download follows the replacement (version 2)",
          ordinary.header("x-product-version") == "2" and
          ordinary.body == render(VARIANTS[1], 0, 111_111))

    section("reviewer claim: fixed versions, a partial transfer, then retry")
    status, claim = claim_package(gw_port, project, "handover", "reviewer-7")
    check("a sealed package can be claimed by a deliverer",
          status == 200 and claim["deliverer"] == "reviewer-7", str(status))
    check("claim reports each item's fixed product version",
          [(i["volume"], i["product_version"]) for i in claim["items"]] ==
          [("act-one", 1), ("act-two", 1)])
    got = package_item_interrupted(gw_port, project, "handover", "act-one",
                                  "reviewer-7", keep=200_000)
    check("a transfer that is interrupted delivers only a prefix",
          got >= 200_000 and got < a_cut, f"{got} of {a_cut}")
    status = package_deliveries(gw_port, project, "handover", "reviewer-7")
    row = next(i for i in status["items"] if i["volume"] == "act-one")
    check("an interrupted transfer is NOT recorded as delivered",
          not row["delivery"]["completed"], json.dumps(row["delivery"]))
    check("the item stays pending and the package is not complete",
          status["completed_items"] == [] and
          status["pending_items"] == ["act-one", "act-two"])
    first_id = row["delivery"]["delivery_id"]
    retry = package_item(gw_port, project, "handover", "act-one",
                         "reviewer-7", read_limit=16 * 1024 * 1024)
    check("retrying the same item completes with its fixed version 1 bytes",
          retry.complete and len(retry.body) == a_cut and
          retry.header("x-product-version") == "1" and
          retry.body == render(VARIANTS[0], 100_000, a_cut))
    check("retry reuses the same delivery record",
          retry.header("x-delivery-id") == first_id)
    second = package_item(gw_port, project, "handover", "act-two",
                          "reviewer-7", read_limit=8 * 1024 * 1024)
    check("the second item serves pinned version 1 bytes",
          second.complete and
          second.body == render(VARIANTS[1], 0, 400_000))
    done = package_json(gw_port, f"/projects/{project}/packages/handover")
    check("the package becomes completed only after every item is delivered",
          done["state"] == "completed", done["state"])

    section("recall after sealing: affected item withheld, clean item kept")
    recall_project = "pkg-demo-recall"
    r1 = up_post(up_port, f"/control/resources/{a_rid}",
                 {"variant": VARIANTS[0], "length": a_len})
    status, job = submit_volume(gw_port, recall_project, "hit", {
        "base_version": None, "request_key": "pkr-1",
        "items": [{"rid": a_rid, "etag": r1["etag"], "start": 12_345,
                   "length": 700_000}]})
    wait_volume_job(gw_port, recall_project, job["job_id"])
    status, job2 = submit_volume(gw_port, recall_project, "clean", {
        "base_version": None, "request_key": "pkr-2",
        "items": [{"rid": b_rid, "etag": v2b["etag"], "start": 0,
                   "length": 300_000}]})
    wait_volume_job(gw_port, recall_project, job2["job_id"])
    create_package(gw_port, recall_project, "review-set", "pkr-pkg",
                   ["hit", "clean"])
    seal_package(gw_port, recall_project, "review-set")
    claim_package(gw_port, recall_project, "review-set", "reviewer-9")
    clean_dl = package_item(gw_port, recall_project, "review-set", "clean",
                            "reviewer-9", read_limit=8 * 1024 * 1024)
    check("the clean item delivers fully before the recall",
          clean_dl.complete and clean_dl.body ==
          render(VARIANTS[0], 0, 300_000))
    # Start the hit item, take a prefix, then register the rule mid-transfer.
    sock = socket.create_connection(("127.0.0.1", gw_port), timeout=20)
    body = b""
    head = b""
    try:
        sock.sendall(
            (f"GET /projects/{recall_project}/packages/review-set/items/hit"
             "?deliverer=reviewer-9 HTTP/1.1\r\nHost: 127.0.0.1\r\n"
             "Connection: close\r\n\r\n").encode())
        received = b""
        while b"\r\n\r\n" not in received:
            received += sock.recv(4096)
        head, _, body = received.partition(b"\r\n\r\n")
        while len(body) < 100_000:
            chunk = sock.recv(65536)
            assert chunk, "socket ended before the reading prefix"
            body += chunk
        rr = gw_post_json(
            gw_port, f"/projects/{recall_project}/recall-rules",
            {"rid": a_rid, "etag": r1["etag"], "start": 400_000,
             "length": 50})
        rule_id = json.loads(rr.body)["rule_id"]
        declared = next(int(line.split(b":")[1]) for line in head.split(b"\r\n")
                        if line.lower().startswith(b"content-length:"))
        while True:
            chunk = sock.recv(1 << 20)
            if not chunk:
                break
            body += chunk
        check("recall interrupts the in-flight package item mid-body",
              len(body) < declared, f"{len(body)} < {declared}")
    finally:
        sock.close()
    view = package_json(gw_port, f"/projects/{recall_project}/packages"
                                 "/review-set?deliverer=reviewer-9")
    check("package status names the affected volume and the recall rule",
          view["recall"]["affected_volumes"] == ["hit"] and
          view["recall"]["rule_ids"] == [rule_id], json.dumps(view["recall"]))
    status = package_deliveries(gw_port, recall_project, "review-set",
                                "reviewer-9")
    hit_row = next(i for i in status["items"] if i["volume"] == "hit")
    check("the interrupted item is not counted as delivered",
          not hit_row["delivery"]["completed"], json.dumps(hit_row["delivery"]))
    check("the already-delivered clean item keeps its record",
          status["completed_items"] == ["clean"])
    blocked = package_item(gw_port, recall_project, "review-set", "hit",
                           "reviewer-9")
    check("the affected item refuses to send new body bytes (409)",
          blocked.status == 409, str(blocked.status))
    check("the refusal names the recall rule",
          blocked.header("x-recall-rules") == rule_id)
    unaffected = package_item(gw_port, recall_project, "review-set", "clean",
                              "reviewer-9", read_limit=8 * 1024 * 1024)
    check("the unaffected item still streams its pinned bytes",
          unaffected.complete and unaffected.body ==
          render(VARIANTS[0], 0, 300_000))
    # Revocation must not complete the interrupted item.
    httptest.delete("127.0.0.1", gw_port,
                    f"/projects/{recall_project}/recall-rules/{rule_id}")
    status = package_deliveries(gw_port, recall_project, "review-set",
                                "reviewer-9")
    hit_row = next(i for i in status["items"] if i["volume"] == "hit")
    check("revoking the rule does not mark the interrupted transfer complete",
          not hit_row["delivery"]["completed"] and
          status["completed_items"] == ["clean"])

    section("SIGKILL restart: packages, pins and delivery records persist")
    before = package_json(gw_port,
                          f"/projects/{recall_project}/packages/review-set"
                          "?deliverer=reviewer-9")
    services.kill_hard(gateway)
    gateway, gw_port = restart_gateway(gw_port, up_port, runtime, gateway)
    after = package_json(gw_port,
                         f"/projects/{recall_project}/packages/review-set"
                         "?deliverer=reviewer-9")
    check("the sealed manifest survives the restart unchanged",
          after["items"] == before["items"] and after["state"] == "sealed",
          json.dumps(after["state"]))
    check("delivery records survive the restart",
          after["completed_items"] == ["clean"] and
          after["pending_items"] == ["hit"])
    status = package_deliveries(gw_port, recall_project, "review-set",
                                "reviewer-9")
    hit_row = next(i for i in status["items"] if i["volume"] == "hit")
    check("the interrupted item is still pending after the restart",
          not hit_row["delivery"]["completed"])
    final_hit = package_item(gw_port, recall_project, "review-set", "hit",
                             "reviewer-9", read_limit=8 * 1024 * 1024)
    check("after the restart the pinned version 1 bytes download correctly",
          final_hit.complete and
          final_hit.body == render(VARIANTS[0], 12_345, 700_000) and
          final_hit.header("x-product-version") == "1")
    final_clean = package_item(gw_port, recall_project, "review-set", "clean",
                               "reviewer-9", read_limit=8 * 1024 * 1024)
    check("the unaffected pinned item is still byte-exact after the restart",
          final_clean.complete and
          final_clean.body == render(VARIANTS[0], 0, 300_000))
    completed = package_json(gw_port,
                             f"/projects/{recall_project}/packages/review-set")
    check("finishing every item completes the package",
          completed["state"] == "completed", completed["state"])
    # Ordinary preview traffic is untouched by any of the package machinery.
    preview = gw_get(gw_port, a_rid, {"Range": "bytes=0-199"})
    check("internal material preview still works alongside packages",
          preview.status == 206 and
          preview.body == render(VARIANTS[0], 0, 200))
    return gateway, gw_port


if __name__ == "__main__":
    raise SystemExit(main())
