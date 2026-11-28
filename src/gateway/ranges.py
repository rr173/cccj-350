"""Parsing and clipping of client ``Range`` headers.

The grammar accepted is RFC 7233's byte-range form, one or more intervals:

    bytes=<start>-<end>      closed interval
    bytes=<start>-           open tail interval
    bytes=-<suffix>          last N bytes

A syntactically invalid header is a **400** and is reported as such; it is
never conflated with a valid header whose intervals all miss the resource
(that is a **416**).  Clipping, ordering and de-duplication rules live here
so the rest of the gateway only deals with validated inclusive intervals.
"""

from __future__ import annotations

from dataclasses import dataclass


class RangeSyntaxError(ValueError):
    """The Range header cannot be parsed (maps to HTTP 400)."""


@dataclass(frozen=True)
class RawInterval:
    start: int | None  # None means a suffix interval (-N)
    end: int | None    # None means open tail (a-)
    suffix: int | None  # set only for suffix intervals


def parse_range_header(header: str) -> list[RawInterval]:
    if header is None:
        return []
    text = header.strip()
    if not text:
        raise RangeSyntaxError("empty Range header")
    if not text.lower().startswith("bytes="):
        # Unknown range units are ignored per RFC 7233 section 3.1.
        return []
    spec = text[len("bytes="):]
    if spec.strip() == "":
        raise RangeSyntaxError("empty byte-range set")
    out: list[RawInterval] = []
    for part in spec.split(","):
        token = part.strip()
        if token == "":
            raise RangeSyntaxError("empty byte-range spec")
        lo_s, sep, hi_s = token.partition("-")
        if sep != "-":
            raise RangeSyntaxError(f"not a byte range: {token!r}")
        if lo_s == "":
            if not hi_s.isdigit():
                raise RangeSyntaxError(f"invalid suffix range: {token!r}")
            n = int(hi_s)
            if n == 0:
                # bytes=-0 asks for zero suffix bytes: valid syntax, but it can
                # never be satisfied.  Keep it as a marker; clipping drops it.
                out.append(RawInterval(None, None, 0))
            else:
                out.append(RawInterval(None, None, n))
            continue
        if not lo_s.isdigit():
            raise RangeSyntaxError(f"invalid range start: {token!r}")
        start = int(lo_s)
        if hi_s == "":
            out.append(RawInterval(start, None, None))
            continue
        if not hi_s.isdigit():
            raise RangeSyntaxError(f"invalid range end: {token!r}")
        end = int(hi_s)
        if end < start:
            raise RangeSyntaxError(f"inverted byte range: {token!r}")
        out.append(RawInterval(start, end, None))
    return out


@dataclass(frozen=True)
class ClipResult:
    intervals: list[tuple[int, int]]  # clipped, request order preserved
    unsatisfiable: int                # count of dropped in-bounds-invalid items


def clip_intervals(raw: list[RawInterval], length: int) -> ClipResult:
    """Clip parsed intervals to a resource of ``length`` bytes.

    Valid but fully out-of-bounds items are dropped; the caller turns an
    all-dropped set into 416.  Duplicate/overlapping intervals are kept, in
    request order, exactly as asked.
    """
    kept: list[tuple[int, int]] = []
    dropped = 0
    for item in raw:
        if item.suffix is not None:
            if length == 0 or item.suffix == 0:
                dropped += 1
                continue
            start = max(0, length - item.suffix)
            kept.append((start, length - 1))
            continue
        assert item.start is not None
        if length == 0 or item.start >= length:
            dropped += 1
            continue
        end = length - 1 if item.end is None else min(item.end, length - 1)
        kept.append((item.start, end))
    return ClipResult(kept, dropped)


def etag_tokens(header: str | None) -> list[str]:
    """Extract unquoted ETag tokens from an If-*-Match header."""
    if not header:
        return []
    out: list[str] = []
    for part in header.split(","):
        token = part.strip()
        if not token:
            continue
        if token.startswith("W/"):
            token = token[2:].strip()
        if len(token) >= 2 and token[0] == '"' and token[-1] == '"':
            token = token[1:-1]
        out.append(token)
    return out


def if_none_match_hit(header: str | None, current_etag: str) -> bool:
    if not header:
        return False
    tokens = etag_tokens(header)
    if "*" in tokens:
        return True
    return current_etag in tokens


def if_range_allows(header: str | None, current_etag: str) -> bool:
    """Return True when Range semantics should apply.

    Only a strong ETag form is understood; an HTTP-date If-Range or a
    non-matching ETag makes us ignore the ranges and serve the whole entity.
    """
    if not header:
        return True
    value = header.strip()
    if value.startswith('"') and value.endswith('"'):
        return value[1:-1] == current_etag
    return False
