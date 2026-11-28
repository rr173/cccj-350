"""Persistent byte cache with coverage proofs per (ETag, interval).

Two stores work together:

* SQLite (WAL) holds *metadata only*: the resource's current ETag/length and
  the list of byte intervals whose contents have been confirmed complete on
  disk for a given ETag.  Coverage proofs are never shared across ETags.
* The blob directory holds the actual bytes.  A segment is written to a
  unique ``.part`` file, fsynced, atomically renamed to its final name, and
  only then is the covering row committed.  Therefore every row in
  ``segments`` corresponds to a fully durable file, and every file without a
  row (or still ending in ``.part``) is provably not a hit.

On startup all leftovers of interrupted writes are discarded, so a crash
mid-write can never be mistaken for a complete segment.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from dataclasses import dataclass

SCHEMA = """
CREATE TABLE IF NOT EXISTS resources (
    rid          TEXT PRIMARY KEY,
    etag         TEXT NOT NULL,
    length       INTEGER NOT NULL,
    content_type TEXT NOT NULL,
    updated_at   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS segments (
    etag   TEXT NOT NULL,
    start  INTEGER NOT NULL,
    \"end\"  INTEGER NOT NULL,
    path   TEXT NOT NULL,
    length INTEGER NOT NULL,
    PRIMARY KEY (etag, start, \"end\")
);
CREATE INDEX IF NOT EXISTS idx_segments_etag ON segments(etag, start);
"""


def _fsync_dir(path: str) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _sanitize(name: str) -> str:
    return "".join(c if c.isalnum() or c in ".-_" else "_" for c in name)


@dataclass(frozen=True)
class Meta:
    rid: str
    etag: str
    length: int
    content_type: str


@dataclass(frozen=True)
class Segment:
    etag: str
    start: int
    end: int  # inclusive
    path: str

    @property
    def length(self) -> int:
        return self.end - self.start + 1


class WriteHandle:
    """A streaming sink for one upstream fetch.

    The bytes are durable and the coverage row exists only after
    :meth:`commit`; :meth:`abort` removes every trace.
    """

    def __init__(self, store: "ByteCache", etag: str, start: int, end: int,
        part_path: str, final_path: str) -> None:
        self._store = store
        self.etag = etag
        self.start = start
        self.end = end
        self.span = end - start + 1
        self._part_path = part_path
        self._final_path = final_path
        self._fh = open(part_path, "wb")
        self.written = 0
        self._closed = False

    def write(self, data: bytes) -> None:
        if self._closed:
            raise RuntimeError("write handle is closed")
        self._fh.write(data)
        self.written += len(data)

    def commit(self) -> None:
        if self.written != self.span:
            self.abort()
            raise ValueError(
                f"refusing to register incomplete segment "
                f"{self.etag}[{self.start},{self.end}]: "
                f"{self.written}/{self.span} bytes")
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self._fh.close()
        self._closed = True
        os.replace(self._part_path, self._final_path)
        _fsync_dir(self._store.blob_dir)
        self._store._register_segment(
            self.etag, self.start, self.end, self._final_path)

    def abort(self) -> None:
        if not self._closed:
            try:
                self._fh.close()
            except OSError:
                pass
            self._closed = True
        try:
            os.unlink(self._part_path)
        except FileNotFoundError:
            pass

    def __enter__(self) -> "WriteHandle":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if not self._closed:
            self.abort()


class ByteCache:
    def __init__(self, db_path: str, blob_dir: str) -> None:
        self.db_path = db_path
        self.blob_dir = blob_dir
        os.makedirs(os.path.dirname(os.path.abspath(db_path)) or ".",
                    exist_ok=True)
        os.makedirs(blob_dir, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            db_path, check_same_thread=False, isolation_level=None)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA busy_timeout=10000")
        self._conn.executescript(SCHEMA)
        self._recover()

    # ------------------------------------------------------------------ recovery
    def _recover(self) -> None:
        """Discard every trace of writes that did not finish durably."""
        with self._lock:
            # 1. Partial files never had a covering row by construction.
            for name in os.listdir(self.blob_dir):
                if name.endswith(".part"):
                    try:
                        os.unlink(os.path.join(self.blob_dir, name))
                    except FileNotFoundError:
                        pass
            # 2. Rows whose backing file is gone cannot be hits.
            rows = self._conn.execute(
                "SELECT etag, start, path FROM segments").fetchall()
            for etag, start, path in rows:
                if not os.path.isfile(path):
                    self._conn.execute(
                        "DELETE FROM segments WHERE etag=? AND start=? AND path=?",
                        (etag, start, path))
            # 3. Coverage for versions that are no longer current cannot be
            #    needed after a restart (no requests survive the restart).
            current = {r[0] for r in self._conn.execute(
                "SELECT etag FROM resources").fetchall()}
            stale = [r[0] for r in self._conn.execute(
                "SELECT DISTINCT etag FROM segments").fetchall()
                if r[0] not in current]
            for etag in stale:
                for path, in self._conn.execute(
                        "SELECT path FROM segments WHERE etag=?",
                        (etag,)).fetchall():
                    try:
                        os.unlink(path)
                    except FileNotFoundError:
                        pass
                self._conn.execute("DELETE FROM segments WHERE etag=?",
                                   (etag,))
            # 4. A renamed blob without a covering row (crash between rename
            #    and row commit) is not a hit; reap it so disk does not leak.
            referenced = {r[0] for r in self._conn.execute(
                "SELECT DISTINCT path FROM segments").fetchall()}
            for name in os.listdir(self.blob_dir):
                if not name.endswith(".bin"):
                    continue
                full = os.path.join(self.blob_dir, name)
                if full not in referenced:
                    try:
                        os.unlink(full)
                    except FileNotFoundError:
                        pass
            _fsync_dir(self.blob_dir)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------ metadata
    def get_meta(self, rid: str) -> Meta | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT rid, etag, length, content_type FROM resources "
                "WHERE rid=?", (rid,)).fetchone()
            return Meta(*row) if row else None

    def put_meta(self, rid: str, etag: str, length: int,
                 content_type: str) -> Meta:
        with self._lock:
            self._conn.execute(
                "INSERT INTO resources(rid, etag, length, content_type, "
                "updated_at) VALUES(?,?,?,?,?) "
                "ON CONFLICT(rid) DO UPDATE SET etag=excluded.etag, "
                "length=excluded.length, content_type=excluded.content_type, "
                "updated_at=excluded.updated_at",
                (rid, etag, length, content_type, time.time()))
            return Meta(rid, etag, length, content_type)

    # ------------------------------------------------------------------ coverage
    def segments(self, etag: str) -> list[Segment]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT etag, start, \"end\", path FROM segments "
                "WHERE etag=? ORDER BY start", (etag,)).fetchall()
            return [Segment(*r) for r in rows]

    def coverage(self, etag: str) -> list[tuple[int, int]]:
        return [(s.start, s.end) for s in self.segments(etag)]

    def missing_ranges(self, etag: str, intervals: list[tuple[int, int]]
                       ) -> list[tuple[int, int]]:
        """Return the un-covered gaps inside the union of ``intervals``.

        Only *complete* segments count as coverage; intervals are inclusive.
        """
        if not intervals:
            return []
        lo = min(i[0] for i in intervals)
        hi = max(i[1] for i in intervals)
        covered = [s for s in self.segments(etag)
                   if s.end >= lo and s.start <= hi]
        gaps: list[tuple[int, int]] = []
        cursor = lo
        for seg in covered:
            if seg.start > cursor:
                gaps.append((cursor, min(seg.start - 1, hi)))
            cursor = max(cursor, seg.end + 1)
            if cursor > hi:
                break
        if cursor <= hi:
            gaps.append((cursor, hi))
        return gaps

    def begin_write(self, etag: str, start: int, end: int) -> WriteHandle:
        if end < start or start < 0:
            raise ValueError("bad interval")
        safe = _sanitize(etag)
        token = f"{os.getpid()}-{threading.get_ident()}-{time.time_ns()}"
        final_path = os.path.join(
            self.blob_dir, f"{safe}.{start}-{end}.bin")
        part_path = os.path.join(
            self.blob_dir, f"{safe}.{start}-{end}.{token}.part")
        return WriteHandle(self, etag, start, end, part_path, final_path)

    def _register_segment(self, etag: str, start: int, end: int,
                          path: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO segments"
                "(etag, start, \"end\", path, length) VALUES(?,?,?,?,?)",
                (etag, start, end, path, end - start + 1))

    def read_plan(self, etag: str, start: int, end: int
                  ) -> list[tuple[str, int, int]]:
        """Return (path, offset, count) sources covering [start, end].

        Raises KeyError if any byte is missing -- callers prefetch first.
        """
        sources: list[tuple[str, int, int]] = []
        cursor = start
        for seg in self.segments(etag):
            if seg.end < cursor or seg.start > end:
                continue
            s = max(seg.start, cursor)
            e = min(seg.end, end)
            if s <= e:
                if not os.path.isfile(seg.path):
                    raise KeyError(
                        f"backing file vanished for {etag}[{seg.start},"
                        f"{seg.end}]")
                sources.append((seg.path, s - seg.start, e - s + 1))
                cursor = e + 1
            if cursor > end:
                break
        if cursor <= end:
            raise KeyError(
                f"no complete coverage for {etag}[{cursor},{end}]")
        return sources
