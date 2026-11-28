"""Local stand-in for the remote audio storage service.

Pure-stdlib HTTP server, bound to loopback only, so nothing touches the public
internet.  Every resource has a fixed length and a *strong* ETag while it is
the current version; ``PUT`` replaces it in place with another version (the
old version remains readable through an ``If-Match``-qualified request until
that version disappears -- here old files are kept, which also lets the demo
prove that conditional reads really distinguish versions).

Failure injection (armed for exactly one request) supports the three failure
shapes the gateway must survive:

* ``swap``       - swap the resource between two reads (If-Match of the old
                   version then yields 412, otherwise the new body is served);
* ``truncate``   - promise a full 206 body but send only part and close;
* ``disconnect`` - accept the request then close without responding at all.
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

from .patterns import VARIANTS, render

MAX_RANGE_SPAN = 1024 * 1024  # the contract: one upstream read <= 1 MiB
WRITE_CHUNK = 256 * 1024


@dataclass
class Version:
    rid: str
    variant: int
    length: int
    etag: str  # without surrounding quotes
    content_type: str
    path: str


class ResourceState:
    def __init__(self, state_dir: str) -> None:
        self._dir = state_dir
        os.makedirs(state_dir, exist_ok=True)
        self._lock = threading.RLock()
        self._current: dict[str, Version] = {}
        self._nonce = 0
        self._fault: dict | None = None
        self._seq = 0
        self.log: list[dict] = []

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    def _next_nonce(self) -> int:
        self._nonce += 1
        return self._nonce

    def put(self, rid: str, variant: int, length: int,
            content_type: str = "audio/x-raw") -> Version:
        if variant not in VARIANTS:
            raise ValueError(f"variant must be one of {VARIANTS}")
        if length < 0:
            raise ValueError("length must be non-negative")
        with self._lock:
            nonce = self._next_nonce()
            etag = f"{rid}-v{variant}-{nonce:x}"
            path = os.path.join(self._dir, f"{rid}.{etag}.bin")
            # Materialize the version on disk in bounded chunks.
            remaining = length
            offset = 0
            with open(path, "wb") as fh:
                while remaining:
                    n = min(WRITE_CHUNK, remaining)
                    fh.write(render(variant, offset, n))
                    offset += n
                    remaining -= n
                fh.flush()
                os.fsync(fh.fileno())
            ver = Version(rid, variant, length, etag, content_type, path)
            self._current[rid] = ver
            return ver

    def current(self, rid: str) -> Version | None:
        with self._lock:
            return self._current.get(rid)

    def list(self) -> dict[str, dict]:
        with self._lock:
            return {rid: self._describe(v) for rid, v in self._current.items()}

    @staticmethod
    def _describe(v: Version) -> dict:
        return {
            "rid": v.rid,
            "variant": v.variant,
            "length": v.length,
            "etag": v.etag,
            "content_type": v.content_type,
        }

    def arm_fault(self, fault: dict | None) -> None:
        with self._lock:
            self._fault = None if fault is None else dict(fault)

    def take_fault(self, rid: str) -> dict | None:
        with self._lock:
            f = self._fault
            if f is None:
                return None
            if f.get("rid") in (None, rid):
                self._fault = None
                return f
            return None

    def current_fault(self) -> dict | None:
        with self._lock:
            return None if self._fault is None else dict(self._fault)

    def record(self, entry: dict) -> None:
        with self._lock:
            self._seq += 1
            entry = dict(entry)
            entry["seq"] = self._seq
            entry["ts"] = round(time.time(), 6)
            self.log.append(entry)


def _unquote_etag(value: str) -> str:
    value = value.strip()
    if value.startswith(('"', "'")) and value.endswith(value[0]):
        value = value[1:-1]
    return value


def _parse_if_match(header: str | None) -> tuple[str | None, bool]:
    """Return (etag without quotes or None, any-match flag)."""
    if not header:
        return None, False
    header = header.strip()
    if header == "*":
        return None, True
    first = header.split(",", 1)[0].strip()
    return _unquote_etag(first), False


def _parse_single_range(header: str, length: int) -> tuple[int, int] | str:
    """Parse a single bytes range.  Return (start,end) or an error marker."""
    if not header.startswith("bytes=") or "," in header:
        return "only a single bytes= interval is supported"
    spec = header[len("bytes="):].strip()
    if not spec:
        return "empty range"
    lo_s, _, hi_s = spec.partition("-")
    try:
        if lo_s == "":
            if hi_s == "":
                return "empty range"
            suffix = int(hi_s)
            if suffix < 0:
                return "negative suffix"
            if suffix == 0:
                return "unsatisfiable"
            start = max(0, length - suffix)
            return start, length - 1
        start = int(lo_s)
        if start < 0:
            return "negative start"
        if hi_s == "":
            end = length - 1
        else:
            end = int(hi_s)
            if end < start:
                return "inverted range"
    except ValueError:
        return "non-integer range"
    if start >= length:
        return "unsatisfiable"
    return start, min(end, length - 1)


class Handler(BaseHTTPRequestHandler):
    server_version = "UpstreamSim/1.0"
    protocol_version = "HTTP/1.1"

    # Silence the default stderr logging; structured logs go to state.log.
    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        return

    @property
    def state(self) -> ResourceState:
        return self.server.state  # type: ignore[attr-defined]

    # ------------------------------------------------------------------ routing
    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        parts = [p for p in parsed.path.split("/") if p]
        if parts == ["healthz"]:
            self._send_json(HTTPStatus.OK, {"ok": True})
            return
        if len(parts) == 2 and parts[0] == "audio":
            self._handle_audio(parts[1], head=False, query=parse_qs(parsed.query))
            return
        if len(parts) == 3 and parts[:2] == ["control", "resources"]:
            v = self.state.current(parts[2])
            if v is None:
                self._send_json(HTTPStatus.NOT_FOUND,
                                {"error": "unknown resource"})
            else:
                self._send_json(HTTPStatus.OK, ResourceState._describe(v))
            return
        if parts == ["control", "resources"]:
            self._send_json(HTTPStatus.OK, self.state.list())
            return
        if parts == ["control", "fault"]:
            self._send_json(HTTPStatus.OK,
                            {"fault": self.state.current_fault()})
            return
        if parts == ["control", "log"]:
            with self.state.lock:
                self._send_json(HTTPStatus.OK, {"log": list(self.state.log)})
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def do_HEAD(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        parts = [p for p in parsed.path.split("/") if p]
        if len(parts) == 2 and parts[0] == "audio":
            self._handle_audio(parts[1], head=True, query=parse_qs(parsed.query))
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        parts = [p for p in parsed.path.split("/") if p]
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        body = json.loads(raw.decode()) if raw else {}
        if len(parts) == 3 and parts[:2] == ["control", "resources"]:
            self._handle_put(parts[2], body, parse_qs(parsed.query))
            return
        if parts == ["control", "fault"]:
            self.state.arm_fault(body)
            self._send_json(HTTPStatus.OK, {"armed": body})
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def do_DELETE(self) -> None:  # noqa: N802
        parts = [p for p in urlparse(self.path).path.split("/") if p]
        if parts == ["control", "fault"]:
            self.state.arm_fault(None)
            self._send_json(HTTPStatus.OK, {"armed": None})
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

    # ------------------------------------------------------------------ control
    def _handle_put(self, rid: str, body: dict, query: dict) -> None:
        variant = int(body.get("variant", query.get("variant", [1])[0]))
        length = int(body.get("length", query.get("length", [0])[0]))
        ctype = body.get("content_type", "audio/x-raw")
        try:
            v = self.state.put(rid, variant, length, ctype)
        except ValueError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return
        self._send_json(HTTPStatus.OK, ResourceState._describe(v))

    # ------------------------------------------------------------------ content
    def _handle_audio(self, rid: str, head: bool, query: dict) -> None:
        etag_req, any_match = _parse_if_match(self.headers.get("If-Match"))
        range_header = self.headers.get("Range")
        fault = None if head else self.state.take_fault(rid)

        # A swap fault happens *before* we choose what to answer.
        if fault is not None and fault.get("mode") == "swap":
            try:
                swapped = self.state.put(
                    rid,
                    int(fault["swap_variant"]),
                    int(fault["swap_length"]),
                )
            except Exception as exc:  # pragma: no cover - demo misconfig
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            self.state.record({"rid": rid, "event": "fault_swap",
                               "new_etag": swapped.etag})

        ver = self.state.current(rid)
        if ver is None:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "unknown resource"})
            return

        if etag_req is not None and etag_req != ver.etag:
            self._send(HTTPStatus.PRECONDITION_FAILED,
                       [("ETag", f'"{ver.etag}"'),
                        ("Content-Length", "0")], b"")
            self.state.record({"rid": rid, "event": "412",
                               "if_match": etag_req, "etag": ver.etag})
            return
        if any_match:
            pass  # resource exists, so * matches

        if fault is not None and fault.get("mode") == "disconnect":
            self.state.record({"rid": rid, "event": "fault_disconnect",
                               "if_match": etag_req, "range": range_header})
            self.close_connection = True
            try:
                self.wfile.flush()
            except OSError:
                pass
            self.connection.shutdown(1)
            self.connection.close()
            return

        if range_header is None:
            # Full GET/HEAD (the gateway is expected never to need this).
            body_len = ver.length
            self._send_headers(HTTPStatus.OK, ver, body_len, None)
            if not head:
                self._stream_file(ver, 0, ver.length, truncate_to=None)
                self.state.record({"rid": rid, "event": "200",
                                   "if_match": etag_req, "range": None,
                                   "etag": ver.etag, "bytes": ver.length})
            return

        parsed_range = _parse_single_range(range_header, ver.length)
        if isinstance(parsed_range, str):
            if parsed_range == "unsatisfiable":
                self._send(HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE,
                           [("Content-Range", f"bytes */{ver.length}"),
                            ("ETag", f'"{ver.etag}"'),
                            ("Content-Length", "0")], b"")
                return
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": parsed_range})
            return
        start, end = parsed_range
        span = end - start + 1
        if span > MAX_RANGE_SPAN:
            self._send_json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                            {"error": f"single read exceeds {MAX_RANGE_SPAN}",
                             "requested": span})
            return

        truncate_to: int | None = None
        if fault is not None and fault.get("mode") == "truncate":
            truncate_to = int(fault.get("truncate_bytes", max(0, span // 2)))
            truncate_to = max(0, min(truncate_to, span))
            self.state.record({"rid": rid, "event": "fault_truncate_armed",
                               "range": [start, end], "promised": span,
                               "send": truncate_to, "etag": ver.etag})

        self._send_headers(HTTPStatus.PARTIAL_CONTENT, ver, span,
                           (start, end, ver.length))
        if head:
            return
        try:
            self._stream_file(ver, start, span, truncate_to)
        except (BrokenPipeError, ConnectionResetError, OSError):
            self.close_connection = True
            return
        sent = span if truncate_to is None else truncate_to
        self.state.record({"rid": rid, "event": "206",
                           "if_match": etag_req, "range": [start, end],
                           "etag": ver.etag, "bytes": sent,
                           "truncated": truncate_to is not None})

    def _send_headers(self, status: HTTPStatus, ver: Version,
                      body_len: int, content_range: tuple[int, int, int] | None
                      ) -> None:
        headers = [
            ("ETag", f'"{ver.etag}"'),
            ("Content-Length", str(body_len)),
            ("Content-Type", ver.content_type),
            ("Accept-Ranges", "bytes"),
            ("Last-Modified", self.date_time_string()),
        ]
        if content_range is not None:
            start, end, total = content_range
            headers.append(("Content-Range",
                            f"bytes {start}-{end}/{total}"))
        self._send(status, headers, None)

    def _stream_file(self, ver: Version, offset: int, count: int,
                     truncate_to: int | None) -> None:
        remaining = count if truncate_to is None else truncate_to
        with open(ver.path, "rb") as fh:
            fh.seek(offset)
            while remaining:
                chunk = fh.read(min(64 * 1024, remaining))
                if not chunk:
                    break  # short file -> premature close, like a broken origin
                self.wfile.write(chunk)
                remaining -= len(chunk)
            self.wfile.flush()
        if truncate_to is not None:
            # Promise unkept: hang up before the declared Content-Length.
            self.close_connection = True
            try:
                self.connection.shutdown(1)
            except OSError:
                pass
            self.connection.close()

    # ------------------------------------------------------------------ helpers
    def _send(self, status: HTTPStatus, headers: list[tuple[str, str]],
              body: bytes | None) -> None:
        self.send_response(status)
        has_cl = False
        for k, v in headers:
            if k.lower() == "content-length":
                has_cl = True
            self.send_header(k, v)
        if body is not None and not has_cl:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body is not None:
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True

    def _send_json(self, status: HTTPStatus, payload: dict | list) -> None:
        raw = json.dumps(payload).encode()
        self._send(status, [("Content-Type", "application/json"),
                            ("Content-Length", str(len(raw)))], raw)


def build_server(host: str, port: int, state_dir: str) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), Handler)
    server.state = ResourceState(state_dir)  # type: ignore[attr-defined]
    server.daemon_threads = True
    return server


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Local upstream simulator")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8081)
    ap.add_argument("--state-dir", default="./runtime/upstream")
    args = ap.parse_args(argv)
    if args.host not in ("127.0.0.1", "localhost", "::1"):
        raise SystemExit("refusing to bind non-loopback interface")
    server = build_server(args.host, args.port, args.state_dir)
    actual_port = server.server_address[1]
    print(f"upstream simulator on http://{args.host}:{actual_port} "
          f"(state {args.state_dir})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
