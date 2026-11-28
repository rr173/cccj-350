"""Persistent hand-over volumes and background production jobs.

A *project* owns a retention quota; a project may keep any number of named
*volumes* and each volume name exposes exactly one published *product*
version at a time.  A production job concatenates ordered byte ranges of
upstream recordings into a private staging file and publishes the result
with a single database transaction once every product byte is durable.

Quota accounting is derived from live state, which keeps it exact under
concurrency and across crashes:

* a volume with an unfinished job contributes ``max(published_length,
  pending_length)`` -- a replacement reserves the larger of old and new;
* an idle volume contributes its published length;
* a volume that never published and has no job contributes zero.

Acceptance, cancellation and publication all run inside one ``BEGIN
IMMEDIATE`` transaction, so two concurrent submissions can never over-commit
the quota and cancel/publication can never both take effect.

Production progress is the *contiguous, fsynced prefix* of the staging file.
It is checkpointed (fsync + database commit) after every upstream read, and
every upstream read is at most 1 MiB, so no restart can lose a reported
prefix and no reported byte is ever requested from upstream again.  A crash
may leave an unreported tail in the staging file; recovery truncates it.
"""

from __future__ import annotations

import hashlib
import json
import os
import queue
import re
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from typing import BinaryIO, Iterator

from .errors import GatewayError
from .upstream import (MAX_FETCH_SPAN, PreconditionFailed, UpstreamClient,
                       UpstreamError, UpstreamNotFound, UpstreamProtocolError,
                       UpstreamTruncated, UpstreamUnavailable)

DEFAULT_QUOTA = 1024 * 1024 * 1024  # 1 GiB per project
PRODUCTION_WORKERS = 4
FETCH_ATTEMPTS = 3          # initial try + two retries for transient faults
ACTIVE = ("queued", "running")

_RID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

SCHEMA = """
CREATE TABLE IF NOT EXISTS projects (
    project TEXT PRIMARY KEY,
    quota   INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS volumes (
    project              TEXT NOT NULL,
    name                 TEXT NOT NULL,
    published_product_id INTEGER,
    next_version         INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (project, name)
);
CREATE TABLE IF NOT EXISTS products (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    project    TEXT NOT NULL,
    name       TEXT NOT NULL,
    version    INTEGER NOT NULL,
    path       TEXT NOT NULL,
    length     INTEGER NOT NULL,
    state      TEXT NOT NULL,
    created_at REAL NOT NULL,
    UNIQUE (project, name, version)
);
CREATE TABLE IF NOT EXISTS jobs (
    id              TEXT PRIMARY KEY,
    project         TEXT NOT NULL,
    name            TEXT NOT NULL,
    base_version    INTEGER,
    request_key     TEXT NOT NULL,
    fingerprint     TEXT NOT NULL,
    items           TEXT NOT NULL,
    total_bytes     INTEGER NOT NULL,
    status          TEXT NOT NULL,
    persisted_bytes INTEGER NOT NULL DEFAULT 0,
    result_version  INTEGER,
    error           TEXT,
    staging_path    TEXT NOT NULL,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL,
    UNIQUE (project, request_key)
);
CREATE INDEX IF NOT EXISTS idx_jobs_volume ON jobs(project, name, status);
CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_one_active
    ON jobs(project, name) WHERE status IN ('queued', 'running');
"""

_JOB_COLS = ("id, project, name, base_version, request_key, fingerprint, "
             "items, total_bytes, status, persisted_bytes, result_version, "
             "error, staging_path, created_at, updated_at")

_PRODUCT_COLS = "id, project, name, version, path, length, state"


class JobCancelled(Exception):
    """The job left the active state while its worker was running."""


class SourceFailure(Exception):
    """An unrecoverable source read: the job must fail explicitly."""


class StorageFailure(Exception):
    """A local staging write/fsync failed."""


class _FileSink:
    """Minimal ``write`` sink handed to :meth:`UpstreamClient.fetch`."""

    def __init__(self, fh: BinaryIO) -> None:
        self._fh = fh

    def write(self, data: bytes) -> None:
        try:
            self._fh.write(data)
        except OSError as exc:  # never let upstream call this transient
            raise StorageFailure(f"staging write failed: {exc}") from exc


class PublishPause:
    """Test-only hook that holds a worker just before it publishes.

    Lets the automated demo kill the gateway between "all bytes durable" and
    "product published" deterministically, then restart it with the upstream
    gone to prove publication needs no source access.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._armed = False
        self._entered = threading.Event()
        self._resume = threading.Event()
        self._resume.set()

    def arm(self) -> None:
        with self._lock:
            self._armed = True
            self._entered.clear()
            self._resume.clear()

    def disarm(self) -> None:
        with self._lock:
            self._armed = False
        self._resume.set()

    @property
    def entered(self) -> bool:
        return self._entered.is_set()

    def wait_if_armed(self, job_id: str) -> None:
        with self._lock:
            armed = self._armed
        if not armed:
            return
        self._entered.set()
        self._resume.wait(timeout=120)


class ProductionPause:
    """Test-only hook that holds a worker after a durable checkpoint.

    ``arm(after_bytes)`` makes the next job stop as soon as it has
    checkpointed at least ``after_bytes``; the demo uses this to kill the
    gateway at a known durable prefix and prove resumption seams.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._after: int | None = None
        self._entered = threading.Event()
        self._resume = threading.Event()
        self._resume.set()
        self.persisted: int | None = None

    def arm(self, after_bytes: int) -> None:
        with self._lock:
            self._after = max(0, int(after_bytes))
            self._entered.clear()
            self._resume.clear()
            self.persisted = None

    def disarm(self) -> None:
        with self._lock:
            self._after = None
        self._resume.set()

    @property
    def entered(self) -> bool:
        return self._entered.is_set()

    def checkpoint_reached(self, produced: int) -> None:
        with self._lock:
            target = self._after
            if target is None or produced < target:
                return
            self._after = None
            self.persisted = produced
        self._entered.set()
        self._resume.wait(timeout=120)


def _fsync_dir(path: str) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def safe_label(value: object, what: str) -> str:
    """Validate a project/volume name; these never become file paths."""
    if not isinstance(value, str):
        raise GatewayError(400, f"{what} must be a string")
    if (not value or len(value) > 128 or value in (".", "..")
            or any(ord(c) < 32 or c in "/\\\x7f" for c in value)):
        raise GatewayError(400, f"invalid {what}: {value!r}")
    return value


def safe_rid(value: object) -> str:
    if (not isinstance(value, str) or not _RID_RE.match(value)
            or value in (".", "..")):
        raise GatewayError(400, f"invalid material id: {value!r}")
    return value


def canonical_etag(value: object) -> str:
    if not isinstance(value, str):
        raise GatewayError(400, "etag must be a string")
    text = value.strip()
    if text.startswith("W/"):
        raise GatewayError(400, "a strong ETag is required")
    if len(text) >= 2 and text[0] == '"' and text[-1] == '"':
        text = text[1:-1]
    if not text or any(c in text for c in ',"\r\n') or len(text) > 512:
        raise GatewayError(400, f"invalid ETag: {value!r}")
    return text


def _int_field(entry: dict, names: tuple[str, ...], what: str,
               minimum: int) -> int:
    for name in names:
        if name in entry:
            value = entry[name]
            if isinstance(value, bool) or not isinstance(value, int):
                raise GatewayError(400, f"{what} must be an integer")
            if value < minimum:
                raise GatewayError(400, f"{what} must be >= {minimum}")
            return value
    raise GatewayError(400, f"missing {what}")


def _str_field(entry: dict, names: tuple[str, ...], what: str) -> object:
    for name in names:
        if name in entry:
            return entry[name]
    raise GatewayError(400, f"missing {what}")


@dataclass(frozen=True)
class Item:
    """One source read of the ordered product."""

    rid: str
    etag: str
    start: int
    length: int  # positive

    @property
    def end(self) -> int:  # exclusive
        return self.start + self.length

    def as_list(self) -> list:
        return [self.rid, self.etag, self.start, self.length]


def parse_items(payload: object) -> tuple[Item, ...]:
    if not isinstance(payload, list) or not payload:
        raise GatewayError(400, "items must be a non-empty list")
    items: list[Item] = []
    for index, entry in enumerate(payload):
        if not isinstance(entry, dict):
            raise GatewayError(400, f"items[{index}] must be an object")
        rid = safe_rid(_str_field(entry, ("rid", "material_id"),
                                  f"items[{index}].rid"))
        etag = canonical_etag(_str_field(
            entry, ("etag", "expected_etag"), f"items[{index}].etag"))
        start = _int_field(entry, ("start", "offset"),
                           f"items[{index}].start", 0)
        length = _int_field(entry, ("length", "size"),
                            f"items[{index}].length", 1)
        items.append(Item(rid, etag, start, length))
    return tuple(items)


def _fingerprint(project: str, volume: str, base_version: int | None,
                 items: tuple[Item, ...]) -> str:
    canonical = json.dumps(
        {"project": project, "volume": volume, "base_version": base_version,
         "items": [i.as_list() for i in items]},
        sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class Job:
    id: str
    project: str
    name: str
    base_version: int | None
    request_key: str
    fingerprint: str
    items: tuple[Item, ...]
    total_bytes: int
    status: str
    persisted_bytes: int
    result_version: int | None
    error: str | None
    staging_path: str
    created_at: float
    updated_at: float

    @property
    def active(self) -> bool:
        return self.status in ACTIVE

    def as_dict(self) -> dict:
        return {
            "job_id": self.id,
            "project": self.project,
            "volume": self.name,
            "state": self.status,
            "persisted_bytes": self.persisted_bytes,
            "total_bytes": self.total_bytes,
            "base_version": self.base_version,
            "product_version": self.result_version,
            "error": self.error,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class Product:
    id: int
    project: str
    name: str
    version: int
    path: str
    length: int
    state: str


@dataclass(frozen=True)
class VolumeInfo:
    project: str
    name: str
    published: Product | None
    active_job: str | None
    next_version: int

    def as_dict(self) -> dict:
        return {
            "project": self.project,
            "volume": self.name,
            "published": None if self.published is None else {
                "version": self.published.version,
                "length": self.published.length,
            },
            "active_job": self.active_job,
            "next_version": self.next_version,
        }


@dataclass
class Download:
    """A product pinned for the lifetime of one response.

    The lease is what makes a download atomic with publication: the selected
    version stays on disk until :meth:`release`, so a concurrent replacement
    cannot unlink bytes still being streamed.
    """

    store: "VolumeStore"
    product: Product
    fh: BinaryIO
    _released: bool = False

    def close(self) -> None:
        self.release()

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        try:
            self.fh.close()
        finally:
            self.store.release(self.product.id)


class VolumeStore:
    def __init__(self, db_path: str, data_dir: str,
                 upstream: UpstreamClient,
                 default_quota: int = DEFAULT_QUOTA,
                 workers: int = PRODUCTION_WORKERS) -> None:
        self.db_path = db_path
        self.data_dir = os.path.abspath(data_dir)
        self.product_dir = os.path.join(self.data_dir, "products")
        self.staging_dir = os.path.join(self.data_dir, "staging")
        self.upstream = upstream
        self.default_quota = int(default_quota)
        if self.default_quota < 0:
            raise ValueError("default quota must be non-negative")
        os.makedirs(os.path.dirname(os.path.abspath(db_path)) or ".",
                    exist_ok=True)
        os.makedirs(self.product_dir, exist_ok=True)
        os.makedirs(self.staging_dir, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            db_path, check_same_thread=False, isolation_level=None)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA busy_timeout=10000")
        self._conn.executescript(SCHEMA)
        self._leases: dict[int, int] = {}
        self.publish_pause = PublishPause()
        self.production_pause = ProductionPause()
        self._queue: queue.Queue[str | None] = queue.Queue()
        self._threads: list[threading.Thread] = []
        resumed = self._recover()
        for index in range(max(1, int(workers))):
            thread = threading.Thread(
                target=self._worker_loop, name=f"volume-worker-{index}",
                daemon=True)
            thread.start()
            self._threads.append(thread)
        # Jobs that were unfinished when the process died continue by
        # themselves; their durable prefix is never re-requested upstream.
        for job_id in resumed:
            self._queue.put(job_id)

    # ------------------------------------------------------------------ plumbing
    def _begin(self) -> None:
        self._conn.execute("BEGIN IMMEDIATE")

    def _commit(self) -> None:
        self._conn.execute("COMMIT")

    def _rollback(self) -> None:
        try:
            self._conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass

    def _product_path(self, job_id: str) -> str:
        return os.path.join(self.product_dir, f"{job_id}.bin")

    def _job_from_row(self, row: tuple) -> Job:
        items = tuple(Item(*entry) for entry in json.loads(row[6]))
        return Job(*row[:6], items, *row[7:])

    def _get_job_locked(self, job_id: str) -> Job | None:
        row = self._conn.execute(
            f"SELECT {_JOB_COLS} FROM jobs WHERE id=?", (job_id,)).fetchone()
        return self._job_from_row(row) if row else None

    def _job_by_key_locked(self, project: str,
                           request_key: str) -> Job | None:
        row = self._conn.execute(
            f"SELECT {_JOB_COLS} FROM jobs WHERE project=? AND request_key=?",
            (project, request_key)).fetchone()
        return self._job_from_row(row) if row else None

    def _product_from_row(self, row: tuple) -> Product:
        return Product(*row)

    def _ensure_project_locked(self, project: str) -> int:
        self._conn.execute(
            "INSERT OR IGNORE INTO projects(project, quota) VALUES(?,?)",
            (project, self.default_quota))
        row = self._conn.execute(
            "SELECT quota FROM projects WHERE project=?", (project,)).fetchone()
        return int(row[0])

    def _published_locked(self, project: str, name: str) -> Product | None:
        row = self._conn.execute(
            f"SELECT p.{', p.'.join(_PRODUCT_COLS.split(', '))} "
            "FROM volumes v JOIN products p ON p.id=v.published_product_id "
            "WHERE v.project=? AND v.name=? AND p.state='published'",
            (project, name)).fetchone()
        return self._product_from_row(row) if row else None

    def _active_job_locked(self, project: str, name: str) -> Job | None:
        row = self._conn.execute(
            f"SELECT {_JOB_COLS} FROM jobs WHERE project=? AND name=? "
            "AND status IN ('queued','running') ORDER BY created_at LIMIT 1",
            (project, name)).fetchone()
        return self._job_from_row(row) if row else None

    def _occupied_locked(self, project: str,
                         exclude: str | None = None) -> int:
        rows = self._conn.execute(
            "SELECT v.name, COALESCE(p.length, 0), "
            "COALESCE(j.total_bytes, 0) FROM volumes v "
            "LEFT JOIN products p ON p.id=v.published_product_id "
            "LEFT JOIN jobs j ON j.project=v.project AND j.name=v.name "
            "AND j.status IN ('queued','running') WHERE v.project=?",
            (project,)).fetchall()
        total = 0
        for name, published, pending in rows:
            if exclude is not None and name == exclude:
                continue
            total += max(int(published), int(pending))
        return total

    def _quota_locked(self, project: str) -> int:
        return self._ensure_project_locked(project)

    # ------------------------------------------------------------------ recovery
    def _recover(self) -> list[str]:
        """Reconcile the database with what is actually durable on disk.

        Returns the ids of jobs that must be queued again.  Product bytes that
        are fully durable but not yet published (crash between the rename and
        the commit) are kept so publication can complete offline; anything
        unreported or unbacked is discarded.
        """
        resumed: list[str] = []
        with self._lock:
            # Products whose retirement committed but whose file removal did
            # not are safe to drop: no response can be holding them here.
            for (path,) in self._conn.execute(
                    "SELECT path FROM products WHERE state!='published'"
            ).fetchall():
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass
            self._conn.execute("DELETE FROM products WHERE state!='published'")
            active = [self._job_from_row(row) for row in self._conn.execute(
                f"SELECT {_JOB_COLS} FROM jobs "
                "WHERE status IN ('queued','running')").fetchall()]
            keep_staging: set[str] = set()
            keep_products: set[str] = set()
            for job in active:
                staging = job.staging_path
                final = self._product_path(job.id)
                ok = True
                try:
                    if job.persisted_bytes == job.total_bytes:
                        if os.path.isfile(staging):
                            if os.path.getsize(staging) < job.total_bytes:
                                ok = False
                            else:
                                self._truncate_fsync(staging, job.total_bytes)
                        elif os.path.isfile(final):
                            if os.path.getsize(final) != job.total_bytes:
                                ok = False
                        else:
                            ok = False
                        if ok:
                            keep_products.add(final)
                    else:
                        if os.path.isfile(staging):
                            if os.path.getsize(staging) < job.persisted_bytes:
                                ok = False
                            else:
                                self._truncate_fsync(staging,
                                                     job.persisted_bytes)
                        elif job.persisted_bytes != 0:
                            ok = False
                except OSError:
                    ok = False
                if ok:
                    keep_staging.add(staging)
                    self._conn.execute(
                        "UPDATE jobs SET status='queued', error=NULL, "
                        "updated_at=? WHERE id=?", (time.time(), job.id))
                    resumed.append(job.id)
                else:
                    self._conn.execute(
                        "UPDATE jobs SET status='failed', "
                        "error='recovery: durable prefix is missing', "
                        "updated_at=? WHERE id=?", (time.time(), job.id))
            # Referenced product files and in-flight publish targets survive.
            referenced = {row[0] for row in self._conn.execute(
                "SELECT path FROM products").fetchall()}
            referenced |= keep_products
            for name in os.listdir(self.product_dir):
                full = os.path.join(self.product_dir, name)
                if os.path.isfile(full) and full not in referenced:
                    try:
                        os.unlink(full)
                    except FileNotFoundError:
                        pass
            for name in os.listdir(self.staging_dir):
                full = os.path.join(self.staging_dir, name)
                if os.path.isfile(full) and full not in keep_staging:
                    try:
                        os.unlink(full)
                    except FileNotFoundError:
                        pass
            _fsync_dir(self.product_dir)
            _fsync_dir(self.staging_dir)
            self._leases.clear()
        return resumed

    @staticmethod
    def _truncate_fsync(path: str, length: int) -> None:
        with open(path, "r+b") as fh:
            fh.truncate(length)
            fh.flush()
            os.fsync(fh.fileno())

    # ------------------------------------------------------------------ quota API
    def set_quota(self, project: str, quota: int) -> dict:
        project = safe_label(project, "project")
        if isinstance(quota, bool) or not isinstance(quota, int) or quota < 0:
            raise GatewayError(400, "quota must be a non-negative integer")
        with self._lock:
            self._conn.execute(
                "INSERT INTO projects(project, quota) VALUES(?,?) "
                "ON CONFLICT(project) DO UPDATE SET quota=excluded.quota",
                (project, quota))
            return {"project": project, "quota": quota,
                    "occupied_bytes": self._occupied_locked(project)}

    def project_info(self, project: str) -> dict:
        project = safe_label(project, "project")
        with self._lock:
            row = self._conn.execute(
                "SELECT quota FROM projects WHERE project=?",
                (project,)).fetchone()
            volumes = [self._volume_info_locked(project, name)
                       for (name,) in self._conn.execute(
                           "SELECT name FROM volumes WHERE project=? "
                           "ORDER BY name", (project,)).fetchall()]
            quota = int(row[0]) if row is not None else self.default_quota
            return {"project": project, "quota": quota,
                    "occupied_bytes": self._occupied_locked(project),
                    "volumes": [v.as_dict() for v in volumes]}

    def _volume_info_locked(self, project: str, name: str) -> VolumeInfo:
        row = self._conn.execute(
            "SELECT next_version FROM volumes WHERE project=? AND name=?",
            (project, name)).fetchone()
        if row is None:
            raise GatewayError(
                404, f"unknown volume {name!r} in project {project!r}")
        active = self._active_job_locked(project, name)
        return VolumeInfo(project, name, self._published_locked(project, name),
                          active.id if active else None, int(row[0]))

    def volume_info(self, project: str, name: str) -> VolumeInfo:
        project = safe_label(project, "project")
        name = safe_label(name, "volume")
        with self._lock:
            return self._volume_info_locked(project, name)

    # ------------------------------------------------------------------ submission
    def submit(self, project: str, name: str, base_version: object,
               request_key: object,
               items_payload: object) -> tuple[Job, bool]:
        """Accept a production job.  Returns ``(job, created)``.

        ``created`` is False when an identical submission (same project,
        request key and content) already exists; that original job is
        returned unchanged even if it has finished or its sources changed.
        """
        project = safe_label(project, "project")
        name = safe_label(name, "volume")
        if base_version is not None:
            if (isinstance(base_version, bool)
                    or not isinstance(base_version, int) or base_version < 1):
                raise GatewayError(400, "base_version must be null or >= 1")
        if (not isinstance(request_key, str) or not request_key
                or len(request_key) > 256
                or any(ord(c) < 32 for c in request_key)):
            raise GatewayError(400, "request_key must be a short string")
        items = parse_items(items_payload)
        total = sum(item.length for item in items)
        fingerprint = _fingerprint(project, name, base_version, items)

        # Same key + same content wins before any source or state check: the
        # original job is still the answer even if it finished or its sources
        # have since been replaced upstream.
        with self._lock:
            existing = self._job_by_key_locked(project, request_key)
            if existing is not None:
                return self._dedupe(existing, fingerprint), False
            self._check_base_locked(project, name, base_version)
            if self._active_job_locked(project, name) is not None:
                raise GatewayError(
                    409, f"volume {name!r} already has an unfinished job")
            quota = self._quota_locked(project)
            occupied = self._occupied_locked(project, exclude=name)
            published = self._published_locked(project, name)
            old_length = published.length if published else 0
            if occupied + max(old_length, total) > quota:
                raise GatewayError(
                    409,
                    f"project retention quota exceeded: "
                    f"{occupied + max(old_length, total)} > {quota}")

        # Source validation happens before acceptance, outside the database
        # transaction: every item must fall inside the upstream's *current*
        # version named by its expected strong ETag.
        self._validate_sources(items)

        with self._lock:
            self._begin()
            try:
                # Re-check everything changed by the unlocked source check.
                existing = self._job_by_key_locked(project, request_key)
                if existing is not None:
                    self._rollback()
                    return self._dedupe(existing, fingerprint), False
                self._check_base_locked(project, name, base_version)
                if self._active_job_locked(project, name) is not None:
                    raise GatewayError(
                        409, f"volume {name!r} already has an unfinished job")
                quota = self._quota_locked(project)
                occupied = self._occupied_locked(project, exclude=name)
                published = self._published_locked(project, name)
                old_length = published.length if published else 0
                if occupied + max(old_length, total) > quota:
                    raise GatewayError(
                        409,
                        f"project retention quota exceeded: "
                        f"{occupied + max(old_length, total)} > {quota}")
                self._conn.execute(
                    "INSERT OR IGNORE INTO volumes"
                    "(project, name, next_version) VALUES(?,?,1)",
                    (project, name))
                job_id = uuid.uuid4().hex
                now = time.time()
                staging = os.path.join(self.staging_dir, f"{job_id}.part")
                self._conn.execute(
                    "INSERT INTO jobs(id, project, name, base_version, "
                    "request_key, fingerprint, items, total_bytes, status, "
                    "persisted_bytes, result_version, error, staging_path, "
                    "created_at, updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (job_id, project, name, base_version, request_key,
                     fingerprint, json.dumps([i.as_list() for i in items]),
                     total, "queued", 0, None, None, staging, now, now))
                job = self._get_job_locked(job_id)
                self._commit()
            except BaseException:
                self._rollback()
                raise
        assert job is not None
        self._queue.put(job.id)
        return job, True

    @staticmethod
    def _dedupe(existing: Job, fingerprint: str) -> Job:
        if existing.fingerprint != fingerprint:
            raise GatewayError(
                409, "request_key already used for a different request")
        return existing

    def _check_base_locked(self, project: str, name: str,
                           base_version: int | None) -> None:
        published = self._published_locked(project, name)
        current = published.version if published else None
        if current != base_version:
            raise GatewayError(
                409,
                f"base_version {base_version!r} is stale; "
                f"current published version is {current!r}")

    def _validate_sources(self, items: tuple[Item, ...]) -> None:
        heads: dict[str, object] = {}
        for item in items:
            if item.rid not in heads:
                try:
                    heads[item.rid] = self.upstream.head(item.rid)
                except UpstreamNotFound as exc:
                    raise GatewayError(
                        409, f"material {item.rid!r} is not available"
                             ) from exc
                except UpstreamError as exc:
                    raise GatewayError(
                        502, f"cannot validate material {item.rid!r}: {exc}"
                             ) from exc
            meta = heads[item.rid]
            if meta.etag != item.etag:
                raise GatewayError(
                    412,
                    f"material {item.rid!r} is at version {meta.etag!r}, "
                    f"not the expected {item.etag!r}")
            if item.end > meta.length:
                raise GatewayError(
                    422,
                    f"item for {item.rid!r} ends at {item.end}, beyond the "
                    f"current version length {meta.length}")

    # ------------------------------------------------------------------ queries
    def get_job(self, project: str, job_id: str) -> Job:
        project = safe_label(project, "project")
        with self._lock:
            job = self._get_job_locked(job_id)
        if job is None or job.project != project:
            raise GatewayError(404, f"unknown job {job_id!r}")
        return job

    def cancel(self, project: str, job_id: str) -> Job:
        project = safe_label(project, "project")
        with self._lock:
            job = self._get_job_locked(job_id)
            if job is None or job.project != project:
                raise GatewayError(404, f"unknown job {job_id!r}")
            if job.status == "done":
                raise GatewayError(
                    409, "job has already published; it cannot be cancelled")
            if job.active:
                self._conn.execute(
                    "UPDATE jobs SET status='cancelled', error='cancelled', "
                    "updated_at=? WHERE id=?", (time.time(), job.id))
                self._remove_job_files_locked(job)
                job = self._get_job_locked(job_id)
        return job

    # ------------------------------------------------------------------ worker
    def _worker_loop(self) -> None:
        while True:
            job_id = self._queue.get()
            if job_id is None:
                return
            try:
                self._run_job(job_id)
            except JobCancelled:
                pass
            except SourceFailure as exc:
                self._safe_fail(job_id, str(exc))
            except StorageFailure as exc:
                self._safe_fail(job_id, str(exc))
            except Exception as exc:  # pragma: no cover - defensive
                self._safe_fail(job_id, f"production error: {exc}")

    def _safe_fail(self, job_id: str, message: str) -> None:
        """Best-effort failure marking; never let a worker thread die loudly."""
        try:
            self._fail(job_id, message)
        except Exception:  # pragma: no cover - database already gone
            pass

    def _run_job(self, job_id: str) -> None:
        with self._lock:
            job = self._get_job_locked(job_id)
            if job is None or not job.active:
                return
            if job.status == "queued":
                self._conn.execute(
                    "UPDATE jobs SET status='running', updated_at=? "
                    "WHERE id=?", (time.time(), job_id))
                job = self._get_job_locked(job_id)
        assert job is not None
        if job.persisted_bytes == job.total_bytes:
            # Everything is already durable: publication must not touch the
            # upstream at all.
            self.publish_pause.wait_if_armed(job_id)
            self._publish(job_id)
            return
        self._produce(job)
        self.publish_pause.wait_if_armed(job_id)
        self._publish(job_id)

    def _produce(self, job: Job) -> None:
        staging = job.staging_path
        os.makedirs(self.staging_dir, exist_ok=True)
        exists = os.path.isfile(staging)
        fh = open(staging, "r+b" if exists else "w+b")
        try:
            fh.seek(0, os.SEEK_END)
            if fh.tell() < job.persisted_bytes:
                raise SourceFailure(
                    "staging file is shorter than the reported durable prefix")
            fh.truncate(job.persisted_bytes)
            fh.seek(job.persisted_bytes)
            fh.flush()
            os.fsync(fh.fileno())
            produced = job.persisted_bytes
            self._checkpoint(job.id, produced)
            for rid, etag, start, end in self._remaining_chunks(job, produced):
                self._ensure_active(job.id)
                self._fetch_chunk(fh, produced, rid, etag, start, end)
                produced += end - start + 1
                # Durability before disclosure: fsync, then the database
                # checkpoint.  A crash in between only loses the *unreported*
                # tail, which recovery truncates; it can never lose bytes
                # already reported as persisted.
                fh.flush()
                os.fsync(fh.fileno())
                # Every read is <= 1 MiB, so checkpoints come at least that
                # frequently along the contiguous prefix.
                self._checkpoint(job.id, produced)
            if produced != job.total_bytes:
                raise SourceFailure("internal: production ended short")
            fh.flush()
            os.fsync(fh.fileno())
        finally:
            fh.close()

    @staticmethod
    def _remaining_chunks(job: Job, produced: int
                          ) -> Iterator[tuple[str, str, int, int]]:
        cursor = 0
        for item in job.items:
            item_end = cursor + item.length
            if produced < item_end:
                consumed = max(0, produced - cursor)
                source = item.start + consumed
                remaining = item.length - consumed
                while remaining:
                    span = min(remaining, MAX_FETCH_SPAN)
                    yield item.rid, item.etag, source, source + span - 1
                    source += span
                    remaining -= span
            cursor = item_end

    def _fetch_chunk(self, fh: BinaryIO, base_pos: int, rid: str, etag: str,
                     start: int, end: int) -> None:
        span = end - start + 1
        last: Exception | None = None
        for attempt in range(1, FETCH_ATTEMPTS + 1):
            fh.seek(base_pos)
            fh.truncate(base_pos)
            try:
                delivered = self.upstream.fetch(
                    rid, etag, start, end, _FileSink(fh))
                if delivered != span:
                    raise UpstreamProtocolError(
                        f"short read {delivered}/{span}")
                return
            except UpstreamNotFound as exc:
                raise SourceFailure(
                    f"source {rid!r} is no longer available") from exc
            except PreconditionFailed as exc:
                raise SourceFailure(
                    f"source {rid!r} version {etag!r} is no longer available"
                ) from exc
            except UpstreamProtocolError as exc:
                raise SourceFailure(
                    f"source {rid!r} returned an unusable response: {exc}"
                ) from exc
            except (UpstreamTruncated, UpstreamUnavailable) as exc:
                last = exc
                time.sleep(0.02 * attempt)
        raise SourceFailure(
            f"source {rid!r} could not deliver {etag}[{start},{end}] "
            f"after {FETCH_ATTEMPTS} attempts: {last}")

    def _ensure_active(self, job_id: str) -> None:
        with self._lock:
            job = self._get_job_locked(job_id)
            if job is None or not job.active:
                raise JobCancelled()

    def _checkpoint(self, job_id: str, produced: int) -> None:
        with self._lock:
            job = self._get_job_locked(job_id)
            if job is None or not job.active:
                raise JobCancelled()
            if produced != job.persisted_bytes:
                self._conn.execute(
                    "UPDATE jobs SET persisted_bytes=?, updated_at=? "
                    "WHERE id=?", (produced, time.time(), job_id))
        self.production_pause.checkpoint_reached(produced)

    # ------------------------------------------------------------------ publish
    def _publish(self, job_id: str) -> bool:
        old_pid: int | None = None
        with self._lock:
            job = self._get_job_locked(job_id)
            if job is None or not job.active:
                return False
            if job.persisted_bytes != job.total_bytes:
                raise SourceFailure(
                    "publication requires the full durable product")
            staging = job.staging_path
            final = self._product_path(job.id)
            if os.path.isfile(staging):
                if os.path.getsize(staging) < job.total_bytes:
                    raise SourceFailure("staging file is incomplete")
                source = staging
            elif os.path.isfile(final) and os.path.getsize(final) == \
                    job.total_bytes:
                # Recovery after a crash between the rename and the commit.
                source = final
            else:
                raise SourceFailure("durable product bytes are missing")
            self._begin()
            try:
                job = self._get_job_locked(job_id)
                if job is None or not job.active:
                    self._rollback()
                    return False
                vol = self._conn.execute(
                    "SELECT next_version FROM volumes WHERE project=? AND "
                    "name=?", (job.project, job.name)).fetchone()
                if vol is None:  # pragma: no cover - created at submit
                    raise SourceFailure("volume row disappeared")
                published = self._published_locked(job.project, job.name)
                current = published.version if published else None
                if current != job.base_version:
                    raise SourceFailure(
                        "base version changed before publication")
                version = int(vol[0])
                if source != final:
                    # Make the complete product durable before the commit
                    # that makes it visible.
                    self._fsync_file(source)
                    os.replace(source, final)
                    _fsync_dir(self.product_dir)
                now = time.time()
                cursor = self._conn.execute(
                    "INSERT INTO products(project, name, version, path, "
                    "length, state, created_at) VALUES(?,?,?,?,?,?,?)",
                    (job.project, job.name, version, final, job.total_bytes,
                     "published", now))
                new_pid = int(cursor.lastrowid)
                self._conn.execute(
                    "UPDATE volumes SET published_product_id=?, "
                    "next_version=? WHERE project=? AND name=?",
                    (new_pid, version + 1, job.project, job.name))
                if published is not None:
                    old_pid = published.id
                    self._conn.execute(
                        "UPDATE products SET state='retired' WHERE id=?",
                        (old_pid,))
                self._conn.execute(
                    "UPDATE jobs SET status='done', result_version=?, "
                    "persisted_bytes=?, error=NULL, updated_at=? WHERE id=?",
                    (version, job.total_bytes, now, job_id))
                self._commit()
            except BaseException:
                self._rollback()
                raise
            if old_pid is not None:
                self._reclaim_locked(old_pid)
        return True

    @staticmethod
    def _fsync_file(path: str) -> None:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _fail(self, job_id: str, message: str) -> None:
        with self._lock:
            job = self._get_job_locked(job_id)
            if job is None:
                return
            if job.active:
                self._conn.execute(
                    "UPDATE jobs SET status='failed', error=?, updated_at=? "
                    "WHERE id=?", (message[:2000], time.time(), job_id))
                self._remove_job_files_locked(job)
            elif job.status == "cancelled":
                self._remove_job_files_locked(job)

    def _remove_job_files_locked(self, job: Job) -> None:
        try:
            os.unlink(job.staging_path)
        except FileNotFoundError:
            pass
        final = self._product_path(job.id)
        row = self._conn.execute(
            "SELECT COUNT(*) FROM products WHERE path=?", (final,)).fetchone()
        if row[0] == 0:
            try:
                os.unlink(final)
            except FileNotFoundError:
                pass

    # ------------------------------------------------------------------ downloads
    def open_download(self, project: str, name: str) -> Download:
        """Pin the currently published product for one response.

        The pin is atomic with publication: a version selected here is
        guaranteed to remain on disk until :meth:`release` is called.
        """
        project = safe_label(project, "project")
        name = safe_label(name, "volume")
        with self._lock:
            product = self._published_locked(project, name)
            if product is None:
                raise GatewayError(
                    404, f"volume {name!r} has no published product")
            if not os.path.isfile(product.path):
                raise GatewayError(
                    500, f"published product for volume {name!r} is missing")
            fh = open(product.path, "rb")
            self._leases[product.id] = self._leases.get(product.id, 0) + 1
        return Download(self, product, fh)

    def release(self, product_id: int) -> None:
        with self._lock:
            count = self._leases.get(product_id, 0)
            if count <= 1:
                self._leases.pop(product_id, None)
            else:
                self._leases[product_id] = count - 1
                return
            self._reclaim_locked(product_id)

    def _reclaim_locked(self, product_id: int) -> None:
        if self._leases.get(product_id, 0) > 0:
            return
        row = self._conn.execute(
            "SELECT path, state FROM products WHERE id=?",
            (product_id,)).fetchone()
        if row is None or row[1] == "published":
            return
        self._conn.execute("DELETE FROM products WHERE id=?", (product_id,))
        try:
            os.unlink(row[0])
        except FileNotFoundError:
            pass

    def product_status(self, project: str, name: str) -> Product | None:
        project = safe_label(project, "project")
        name = safe_label(name, "volume")
        with self._lock:
            return self._published_locked(project, name)

    # ------------------------------------------------------------------ lifecycle
    def close(self) -> None:
        for _ in self._threads:
            self._queue.put(None)
        for thread in self._threads:
            thread.join(timeout=2.0)
        with self._lock:
            self._conn.close()
