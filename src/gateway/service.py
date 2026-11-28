"""Gateway orchestration: version pinning, gap fetching and streaming.

Request lifecycle (all body bytes of one response share one ETag):

1. Resolve the current version (HEAD upstream, record in SQLite).
2. Evaluate conditional headers (If-None-Match -> 304; If-Range may void
   ranges; parse Range, distinguishing 400 syntax errors from 416).
3. **Before any body byte is sent**, compute the gaps between requested
   intervals and this ETag's confirmed coverage, split them into fetches of
   at most 1 MiB and fill them.  A 412 here means the version changed before
   we started: reselect once and recompute.  Truncation/disconnection aborts
   the partial segment and retries with the same ETag; nothing short is ever
   committed.
4. Stream the answer from local cache files only.  A failure at this stage
   aborts the HTTP transfer (the declared Content-Length is left unmet)
   rather than splicing in another version or hiding the gap.

Memory stays bounded: bytes move in 64 KiB chunks straight to/from disk; a
global buffer budget caps the number of concurrent body transfers so total
in-memory body buffering cannot exceed 4 MiB.
"""

from __future__ import annotations

import os
import threading
import itertools
from dataclasses import dataclass

from .cache import ByteCache, Meta
from .ranges import (ClipResult, RangeSyntaxError, clip_intervals,
                     if_none_match_hit, if_range_allows, parse_range_header)
from .upstream import (MAX_FETCH_SPAN, PreconditionFailed, ResourceMeta,
                       UpstreamError, UpstreamClient, UpstreamNotFound,
                       UpstreamTruncated, UpstreamUnavailable)

STREAM_CHUNK = 64 * 1024
# A transfer in flight holds at most two 64 KiB chunks (one read from the
# cache file, one handed to the ASGI layer); the semaphore below limits the
# number of concurrent transfers so the aggregate body-buffer footprint
# cannot exceed 4 MiB.
PER_REQUEST_BUDGET = 2 * STREAM_CHUNK
GLOBAL_BODY_BUDGET = 4 * 1024 * 1024
FETCH_ATTEMPTS = 3  # one initial + two retries for truncation/disconnect


class GatewayError(Exception):
    def __init__(self, status: int, message: str,
                 extra_headers: dict[str, str] | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.message = message
        self.extra_headers = extra_headers or {}


class MidStreamAbort(Exception):
    """Raised inside a response generator to prove interruption semantics."""


@dataclass
class PreparedResponse:
    status: int
    intervals: list[tuple[int, int]]  # inclusive, request order; [] for full
    meta: Meta
    multipart: bool
    content_length: int
    content_type: str
    headers: dict[str, str]


class BufferBudget:
    def __init__(self, total: int, reservation: int) -> None:
        self.capacity = total // reservation
        self._sem = threading.BoundedSemaphore(self.capacity)
        self.reservation = reservation
        self._active = 0
        self._peak = 0
        self._lock = threading.Lock()

    def acquire(self) -> None:
        self._sem.acquire()
        with self._lock:
            self._active += 1
            self._peak = max(self._peak, self._active)

    def release(self) -> None:
        with self._lock:
            self._active -= 1
        self._sem.release()

    def metrics(self) -> dict:
        with self._lock:
            return {
                "capacity_streams": self.capacity,
                "active_streams": self._active,
                "peak_streams": self._peak,
                "reserved_per_stream": self.reservation,
                "peak_body_buffers": self._peak * self.reservation,
                "body_buffer_cap": self.capacity * self.reservation,
            }


class AbortController:
    """Test-only mid-stream fault: abort after N delivered bytes."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._armed: dict[str, int] = {}

    def arm(self, rid: str, after_bytes: int) -> None:
        with self._lock:
            self._armed[rid] = int(after_bytes)

    def clear(self, rid: str | None = None) -> None:
        with self._lock:
            if rid is None:
                self._armed.clear()
            else:
                self._armed.pop(rid, None)

    def tick(self, rid: str, n: int) -> None:
        with self._lock:
            if rid not in self._armed:
                return
            self._armed[rid] -= n
            if self._armed[rid] <= 0:
                del self._armed[rid]
                raise MidStreamAbort(
                    f"injected abort for {rid} after {n} bytes")


def split_gaps(gaps: list[tuple[int, int]], max_span: int
               ) -> list[tuple[int, int]]:
    plan: list[tuple[int, int]] = []
    for start, end in gaps:
        cur = start
        while cur <= end:
            stop = min(end, cur + max_span - 1)
            plan.append((cur, stop))
            cur = stop + 1
    return plan


class Service:
    def __init__(self, upstream: UpstreamClient, cache: ByteCache) -> None:
        self.upstream = upstream
        self.cache = cache
        self.budget = BufferBudget(GLOBAL_BODY_BUDGET, PER_REQUEST_BUDGET)
        self.aborts = AbortController()
        self._boundary_seq = itertools.count(1)
        self._boundary_lock = threading.Lock()

    # ------------------------------------------------------------------ version
    def _head_current(self, rid: str) -> Meta:
        try:
            remote: ResourceMeta = self.upstream.head(rid)
        except ValueError as exc:
            raise GatewayError(400, str(exc)) from exc
        except UpstreamNotFound as exc:
            raise GatewayError(404, str(exc)) from exc
        except UpstreamUnavailable as exc:
            cached = self.cache.get_meta(rid)
            if cached is not None:
                # Offline but fully local answers remain possible; the ETag
                # we declare honestly identifies the cached version.
                return cached
            raise GatewayError(502, f"upstream unavailable: {exc}") from exc
        except UpstreamError as exc:
            raise GatewayError(502, f"upstream error: {exc}") from exc
        return self.cache.put_meta(rid, remote.etag, remote.length,
                                   remote.content_type)

    def _reselect(self, rid: str) -> Meta:
        try:
            remote = self.upstream.head(rid)
        except UpstreamError as exc:
            raise GatewayError(502,
                               f"version changed but reselect failed: {exc}"
                               ) from exc
        return self.cache.put_meta(rid, remote.etag, remote.length,
                                   remote.content_type)

    # ------------------------------------------------------------------ prepare
    def prepare(self, rid: str, range_header: str | None,
                if_none_match: str | None, if_range: str | None,
                head_only: bool) -> PreparedResponse:
        """Resolve version, conditionals and fill every cache gap."""
        meta = self._head_current(rid)

        if if_none_match_hit(if_none_match, meta.etag):
            return PreparedResponse(
                status=304, intervals=[], meta=meta, multipart=False,
                content_length=0, content_type=meta.content_type,
                headers={"ETag": f'"{meta.etag}"', "Content-Length": "0"})

        want_full = True
        raw = []
        if range_header is not None:
            try:
                raw = parse_range_header(range_header)
            except RangeSyntaxError as exc:
                # Explicit 400: never conflate bad syntax with 416.
                raise GatewayError(400, f"malformed Range header: {exc}")
            if raw and not if_range_allows(if_range, meta.etag):
                raw = []  # If-Range mismatch: ignore ranges, serve whole.
            want_full = not raw

        clip: ClipResult | None = None
        if want_full:
            intervals = [(0, meta.length - 1)] if meta.length > 0 else []
        else:
            clip = clip_intervals(raw, meta.length)
            if not clip.intervals:
                raise GatewayError(
                    416, "no satisfiable byte range",
                    extra_headers={
                        "Content-Range": f"bytes */{meta.length}",
                        "ETag": f'"{meta.etag}"',
                        "Content-Length": "0"})
            intervals = clip.intervals

        # All upstream body reads happen here, before the first body byte.
        # A HEAD still pins the current version but never pulls body bytes.
        if not head_only:
            meta, intervals = self._ensure_coverage(
                rid, meta, intervals, raw, want_full)

        base_headers = {
            "ETag": f'"{meta.etag}"',
            "Accept-Ranges": "bytes",
            "Content-Type": meta.content_type,
        }
        if want_full:
            headers = {**base_headers, "Content-Length": str(meta.length)}
            return PreparedResponse(200, intervals, meta, False,
                                    meta.length, meta.content_type, headers)
        if len(intervals) == 1:
            s, e = intervals[0]
            span = e - s + 1
            headers = {**base_headers,
                       "Content-Length": str(span),
                       "Content-Range": f"bytes {s}-{e}/{meta.length}"}
            return PreparedResponse(206, intervals, meta, False, span,
                                    meta.content_type, headers)
        boundary, length = self._multipart_layout(meta, intervals)
        ctype = (f"multipart/byteranges; boundary={boundary}")
        headers = {**base_headers, "Content-Length": str(length),
                   "Content-Type": ctype}
        return PreparedResponse(206, intervals, meta, True, length, ctype,
                                headers)

    # ------------------------------------------------------------------ coverage
    def _ensure_coverage(self, rid: str, meta: Meta,
                         intervals: list[tuple[int, int]],
                         raw: list, want_full: bool
                         ) -> tuple[Meta, list[tuple[int, int]]]:
        reselections = 0
        current = meta
        while True:
            gaps = self.cache.missing_ranges(current.etag, intervals)
            if not gaps:
                return current, intervals
            plan = split_gaps(gaps, MAX_FETCH_SPAN)
            try:
                self._fetch_plan(rid, current, plan)
                return current, intervals
            except PreconditionFailed:
                # No body byte has been sent: reselection is still legal.
                reselections += 1
                if reselections > 1:
                    raise GatewayError(
                        502, "upstream version changed repeatedly; aborting")
                current = self._reselect(rid)
                # The new version may have a different length: recompute the
                # intervals against it rather than fetching stale offsets.
                intervals = self._reclip(raw, want_full, current)
                if not intervals:
                    raise GatewayError(
                        416, "range no longer satisfiable after version change",
                        extra_headers={
                            "Content-Range": f"bytes */{current.length}",
                            "ETag": f'"{current.etag}"',
                            "Content-Length": "0"})

    @staticmethod
    def _reclip(raw: list, want_full: bool,
                meta: Meta) -> list[tuple[int, int]]:
        if want_full:
            return [(0, meta.length - 1)] if meta.length > 0 else []
        return clip_intervals(raw, meta.length).intervals

    def _fetch_plan(self, rid: str, meta: Meta,
                    plan: list[tuple[int, int]]) -> None:
        for start, end in plan:
            self._fetch_one(rid, meta, start, end)

    def _fetch_one(self, rid: str, meta: Meta, start: int, end: int) -> None:
        last_exc: Exception | None = None
        for attempt in range(FETCH_ATTEMPTS):
            handle = self.cache.begin_write(meta.etag, start, end)
            try:
                n = self.upstream.fetch(rid, meta.etag, start, end, handle)
                if n != end - start + 1:  # defensive; fetch already checks
                    raise UpstreamTruncated("length mismatch")
                handle.commit()
                return
            except PreconditionFailed:
                handle.abort()
                raise  # handled by _ensure_coverage
            except (UpstreamTruncated, UpstreamUnavailable) as exc:
                handle.abort()
                last_exc = exc
                continue
            except UpstreamError as exc:
                handle.abort()
                raise GatewayError(502, f"upstream protocol error: {exc}"
                                   ) from exc
        raise GatewayError(
            502,
            f"upstream could not deliver {meta.etag}[{start},{end}] "
            f"after {FETCH_ATTEMPTS} attempts: {last_exc}")

    # ------------------------------------------------------------------ multipart
    def _multipart_layout(self, meta: Meta,
                          intervals: list[tuple[int, int]]
                          ) -> tuple[str, int]:
        with self._boundary_lock:
            seq = next(self._boundary_seq)
        boundary = f"gwb{os.urandom(8).hex()}{seq}"
        total = 0
        for s, e in intervals:
            total += len(self._part_header(boundary, meta, s, e))
            total += e - s + 1
            total += 2  # CRLF after each part body
        total += len(f"--{boundary}--\r\n")
        return boundary, total

    def _part_header(self, boundary: str, meta: Meta, s: int, e: int) -> bytes:
        return (
            f"--{boundary}\r\n"
            f"Content-Type: {meta.content_type}\r\n"
            f"Content-Range: bytes {s}-{e}/{meta.length}\r\n\r\n"
        ).encode("ascii")

    # ------------------------------------------------------------------ streaming
    def stream(self, rid: str, prepared: PreparedResponse,
               boundary: str | None = None):
        """Yield response bytes from cache; used only for GET."""
        self.budget.acquire()
        try:
            etag = prepared.meta.etag
            if prepared.multipart:
                assert boundary is not None
                for s, e in prepared.intervals:
                    yield self._part_header(boundary, prepared.meta, s, e)
                    yield from self._stream_interval(rid, etag, s, e)
                    yield b"\r\n"
                yield f"--{boundary}--\r\n".encode("ascii")
            else:
                for s, e in prepared.intervals:
                    yield from self._stream_interval(rid, etag, s, e)
        finally:
            self.budget.release()

    def _stream_interval(self, rid: str, etag: str, start: int, end: int):
        sources = self.cache.read_plan(etag, start, end)
        for path, offset, count in sources:
            with open(path, "rb") as fh:
                fh.seek(offset)
                remaining = count
                while remaining:
                    chunk = fh.read(min(STREAM_CHUNK, remaining))
                    if not chunk:
                        # Coverage row promised bytes the file cannot give:
                        # cut the transfer rather than invent data.
                        raise MidStreamAbort(
                            f"cache file {path} ended early")
                    self.aborts.tick(rid, len(chunk))
                    remaining -= len(chunk)
                    yield chunk

    def multipart_boundary(self, prepared: PreparedResponse) -> str | None:
        if not prepared.multipart:
            return None
        # Re-derive the same boundary embedded in the Content-Type header.
        ctype = prepared.headers["Content-Type"]
        marker = "boundary="
        return ctype[ctype.index(marker) + len(marker):]
