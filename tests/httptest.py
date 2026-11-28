"""Minimal test HTTP client built on raw sockets.

Unlike ``requests``/``httpx`` this client reports *how the response ended*:
the gateway's interruption guarantee means callers must be able to tell a
complete response (exactly Content-Length bytes, clean close framing) from a
truncated one.  Everything here is stdlib only and talks to loopback.
"""

from __future__ import annotations

import http.client
import json
import socket
from dataclasses import dataclass


@dataclass
class RawResponse:
    status: int
    reason: str
    headers: dict[str, str]
    body: bytes
    complete: bool  # False when the socket ended before Content-Length

    def header(self, name: str) -> str | None:
        return self.headers.get(name.lower())


def _request(host: str, port: int, method: str, path: str,
             headers: dict[str, str] | None = None,
             body: bytes | None = None,
             read_limit: int | None = None) -> RawResponse:
    conn = http.client.HTTPConnection(host, port, timeout=20)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        declared = int(hdrs.get("content-length", "0"))
        want = declared if read_limit is None else min(declared, read_limit)
        chunks: list[bytes] = []
        remaining = want
        complete = True
        while remaining:
            try:
                chunk = resp.read(min(65536, remaining))
            except http.client.IncompleteRead as exc:
                # The transfer was cut short: keep the delivered prefix so
                # the caller can prove interruption semantics.
                partial = exc.partial or b""
                if partial:
                    chunks.append(partial)
                    remaining -= len(partial)
                complete = False
                break
            if not chunk:
                complete = False
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        if complete and read_limit is None:
            # Detect extra/clean framing: try one more byte only when we were
            # supposed to consume the whole body.
            tail = resp.read(1)
            if tail:
                complete = False
        return RawResponse(resp.status, resp.reason, hdrs,
                           b"".join(chunks), complete)
    except (http.client.IncompleteRead, socket.timeout, ConnectionError,
            OSError, http.client.HTTPException) as exc:
        # Caller asked us to treat an interrupted transfer as data, not crash.
        raise ConnectionError(f"HTTP call failed: {exc}") from exc
    finally:
        conn.close()


def get(host: str, port: int, path: str,
        headers: dict[str, str] | None = None,
        read_limit: int | None = None) -> RawResponse:
    return _request(host, port, "GET", path, headers, read_limit=read_limit)


def head(host: str, port: int, path: str,
         headers: dict[str, str] | None = None) -> RawResponse:
    return _request(host, port, "HEAD", path, headers)


def post_json(host: str, port: int, path: str, payload: dict) -> RawResponse:
    raw = json.dumps(payload).encode()
    return _request(host, port, "POST", path,
                    {"Content-Type": "application/json",
                     "Content-Length": str(len(raw))}, raw)


def delete(host: str, port: int, path: str) -> RawResponse:
    return _request(host, port, "DELETE", path)


def wait_ready(host: str, port: int, path: str = "/healthz",
               tries: int = 100, delay: float = 0.1) -> None:
    import time
    last = None
    for _ in range(tries):
        try:
            r = get(host, port, path)
            if r.status == 200:
                return
        except ConnectionError as exc:
            last = exc
        time.sleep(delay)
    raise RuntimeError(f"service at {host}:{port} never became ready: {last}")


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
