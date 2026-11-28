"""Strict HTTP client for the local upstream simulator.

Every upstream interaction is a fresh loopback TCP connection (the simulator
may close the socket at any time as part of fault injection, so pooling would
turn injected faults into confusing connection-reuse bugs).  Reads are
streamed to a sink in bounded chunks -- the client never holds a whole
resource in memory.

Nothing returned by this module is trusted: status, ETag, Content-Range and
body length are all validated.  Any deviation from the expected single
``206`` for exactly the requested interval of the requested ETag is raised as
a typed error, so the gateway can never register foreign or truncated bytes.
"""

from __future__ import annotations

import http.client
import socket
from dataclasses import dataclass

MAX_FETCH_SPAN = 1024 * 1024  # contract: one upstream read <= 1 MiB
READ_CHUNK = 64 * 1024
DEFAULT_TIMEOUT = 15.0


class UpstreamError(Exception):
    """Base class for every upstream failure."""


class PreconditionFailed(UpstreamError):
    """Upstream answered 412: the requested ETag is no longer current."""

    def __init__(self, current_etag: str | None = None) -> None:
        super().__init__("412 precondition failed")
        self.current_etag = current_etag


class UpstreamTruncated(UpstreamError):
    """The origin promised N bytes but sent fewer (or dropped the socket)."""


class UpstreamProtocolError(UpstreamError):
    """Status/headers that do not match the agreed contract."""


class UpstreamUnavailable(UpstreamError):
    """Connection-level failure (reset, timeout, no response at all)."""


class UpstreamNotFound(UpstreamError):
    """The origin has no such resource (HTTP 404)."""


@dataclass(frozen=True)
class ResourceMeta:
    rid: str
    etag: str
    length: int
    content_type: str


def _etag_unquote(value: str | None) -> str | None:
    if value is None:
        return None
    value = value.strip()
    if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
        return value[1:-1]
    if value.startswith("W/"):
        raise UpstreamProtocolError("upstream returned a weak ETag")
    return value or None


def _new_conn(host: str, port: int, timeout: float) -> http.client.HTTPConnection:
    return http.client.HTTPConnection(host, port, timeout=timeout)


def _path(rid: str) -> str:
    # Resource ids are restricted tokens; keep the URL simple and reject
    # anything that could smuggle path separators or query fragments.
    if not rid or not all(c.isalnum() or c in ".-_" for c in rid) or rid in (
            ".", ".."):
        raise ValueError(f"unsafe resource id: {rid!r}")
    return f"/audio/{rid}"


class UpstreamClient:
    def __init__(self, host: str, port: int, timeout: float = DEFAULT_TIMEOUT):
        self.host = host
        self.port = port
        self.timeout = timeout

    # ------------------------------------------------------------------ helpers
    def _request(self, method: str, rid: str, headers: dict[str, str]
                 ) -> http.client.HTTPResponse:
        conn = _new_conn(self.host, self.port, self.timeout)
        try:
            conn.request(method, _path(rid), headers=headers)
            resp = conn.getresponse()
        except (socket.gaierror, socket.timeout, TimeoutError,
                ConnectionError, OSError, http.client.HTTPException) as exc:
            conn.close()
            raise UpstreamUnavailable(str(exc)) from exc
        # The caller owns resp (and therefore the connection); on error we
        # close here.
        resp._gw_conn = conn  # type: ignore[attr-defined]
        return resp

    @staticmethod
    def _close(resp: http.client.HTTPResponse | None) -> None:
        if resp is None:
            return
        conn = getattr(resp, "_gw_conn", None)
        try:
            resp.close()
        finally:
            if conn is not None:
                conn.close()

    # ------------------------------------------------------------------ metadata
    def head(self, rid: str) -> ResourceMeta:
        resp = self._request("HEAD", rid, {"Connection": "close"})
        try:
            if resp.status == 404:
                raise UpstreamNotFound(f"upstream has no resource {rid!r}")
            if resp.status != 200:
                raise UpstreamProtocolError(
                    f"HEAD unexpected status {resp.status}")
            etag = _etag_unquote(resp.getheader("ETag"))
            if not etag:
                raise UpstreamProtocolError("HEAD without ETag")
            length = resp.getheader("Content-Length")
            if length is None or int(length) < 0:
                raise UpstreamProtocolError("HEAD without Content-Length")
            ctype = resp.getheader("Content-Type") or "application/octet-stream"
            return ResourceMeta(rid, etag, int(length), ctype)
        finally:
            self._close(resp)

    # ------------------------------------------------------------------ range GET
    def fetch(self, rid: str, etag: str, start: int, end: int, sink) -> int:
        """Fetch the closed interval ``[start, end]`` of exactly ``etag``.

        Bytes are streamed into ``sink.write(bytes)`` as they arrive.
        Returns the number of bytes delivered (always ``end-start+1`` on
        success).  Raises a subclass of :class:`UpstreamError` otherwise; in
        that case the sink has received only a prefix and must be discarded.
        """
        span = end - start + 1
        if span <= 0:
            raise ValueError("empty interval")
        if span > MAX_FETCH_SPAN:
            raise ValueError(
                f"refusing upstream read of {span} bytes "
                f"(limit {MAX_FETCH_SPAN})")

        headers = {
            "If-Match": f'"{etag}"',
            "Range": f"bytes={start}-{end}",
            "Connection": "close",
        }
        resp = self._request("GET", rid, headers)
        try:
            if resp.status == 412:
                current = _etag_unquote(resp.getheader("ETag"))
                raise PreconditionFailed(current)
            if resp.status != 206:
                raise UpstreamProtocolError(
                    f"expected 206, got {resp.status}")
            body_etag = _etag_unquote(resp.getheader("ETag"))
            if body_etag != etag:
                raise UpstreamProtocolError(
                    f"ETag mismatch: asked {etag!r}, got {body_etag!r}")
            self._check_content_range(resp, start, end)
            declared = resp.getheader("Content-Length")
            if declared is None or int(declared) != span:
                raise UpstreamProtocolError(
                    f"Content-Length {declared!r} != expected {span}")

            received = 0
            while received < span:
                chunk = resp.read(min(READ_CHUNK, span - received))
                if not chunk:
                    raise UpstreamTruncated(
                        f"upstream sent {received}/{span} bytes then closed")
                sink.write(chunk)
                received += len(chunk)
            # Ensure no extra unexpected bytes trail the promised body.
            extra = resp.read(1)
            if extra:
                raise UpstreamProtocolError("upstream sent more than promised")
            return received
        except http.client.IncompleteRead as exc:
            raise UpstreamTruncated(str(exc)) from exc
        except (socket.timeout, TimeoutError, ConnectionError, OSError,
                http.client.HTTPException) as exc:
            raise UpstreamUnavailable(str(exc)) from exc
        finally:
            self._close(resp)

    @staticmethod
    def _check_content_range(resp: http.client.HTTPResponse,
                             start: int, end: int) -> None:
        value = resp.getheader("Content-Range")
        if not value or not value.startswith("bytes "):
            raise UpstreamProtocolError("missing Content-Range on 206")
        spec, _, total_s = value[len("bytes "):].partition("/")
        lo_s, _, hi_s = spec.partition("-")
        try:
            lo, hi, total = int(lo_s), int(hi_s), int(total_s)
        except ValueError as exc:
            raise UpstreamProtocolError(
                f"unparseable Content-Range {value!r}") from exc
        if (lo, hi) != (start, end):
            raise UpstreamProtocolError(
                f"Content-Range {lo}-{hi} != requested {start}-{end}")
        if total <= end:
            raise UpstreamProtocolError(
                f"Content-Range total {total} inconsistent with end {end}")
