#!/usr/bin/env python3
"""Unit and integration tests for hand-over volumes and background production.

Unit tests use an in-process fake upstream so timing and failure injection are
deterministic.  Integration tests start the real simulator and gateway and
exercise the HTTP surface, including a slow download that overlaps a
replacement and a SIGKILL that interrupts production.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import sqlite3
import sys
import tempfile
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(ROOT, "src"))

import httptest  # noqa: E402
import services  # noqa: E402
from gateway.errors import GatewayError  # noqa: E402
from gateway.upstream import (PreconditionFailed, ResourceMeta,  # noqa: E402
                              UpstreamNotFound)
from gateway.volumes import VolumeStore  # noqa: E402
from upstream_sim.patterns import render  # noqa: E402


class FakeUpstream:
    """Deterministic in-process source with range accounting."""

    def __init__(self, resources: dict[str, tuple[str, int, int]] | None = None):
        # rid -> (etag, length, variant)
        self.resources = dict(resources or {})
        self.fetches: list[tuple[str, str, int, int]] = []
        self.heads: list[str] = []
        self.fail_fetch = False

    def add(self, rid: str, etag: str, length: int, variant: int) -> None:
        self.resources[rid] = (etag, length, variant)

    def swap(self, rid: str, etag: str) -> None:
        _old, length, variant = self.resources[rid]
        self.resources[rid] = (etag, length, variant)

    def head(self, rid: str) -> ResourceMeta:
        self.heads.append(rid)
        if rid not in self.resources:
            raise UpstreamNotFound(rid)
        etag, length, _ = self.resources[rid]
        return ResourceMeta(rid, etag, length, "audio/x-raw")

    def fetch(self, rid: str, etag: str, start: int, end: int, sink) -> int:
        self.fetches.append((rid, etag, start, end))
        if self.fail_fetch:
            raise PreconditionFailed()
        cur_etag, length, variant = self.resources[rid]
        if etag != cur_etag:
            raise PreconditionFailed(cur_etag)
        if end >= length:
            raise AssertionError("fake read beyond the resource")
        data = render(variant, start, end - start + 1)
        sink.write(data)
        return len(data)


class StoreCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="gw-vol-")
        self.up = FakeUpstream()
        self.up.add("a", "a-1", 8 * 1024 * 1024, 1)
        self.up.add("b", "b-1", 4 * 1024 * 1024, 2)
        self.store = self.new_store(quota=64 * 1024 * 1024)

    def tearDown(self):
        try:
            self.store.close()
        finally:
            shutil.rmtree(self.tmp, ignore_errors=True)

    def new_store(self, quota: int, workers: int = 2) -> VolumeStore:
        return VolumeStore(os.path.join(self.tmp, "v.sqlite3"),
                           os.path.join(self.tmp, "data"), self.up,
                           default_quota=quota, workers=workers)

    def submit(self, vol="v", key="k1", items=None, base=None,
               project="p", status_check=True):
        if items is None:
            items = [{"rid": "a", "etag": "a-1", "start": 0, "length": 1000}]
        return self.store.submit(project, vol, base, key, items)

    def wait_finished(self, job, timeout=20.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            current = self.store.get_job(job.project, job.id)
            if not current.active:
                return current
            time.sleep(0.01)
        self.fail(f"job {job.id} never finished")

    def download_bytes(self, vol="v", project="p"):
        lease = self.store.open_download(project, vol)
        try:
            data = lease.fh.read()
            return lease.product, data
        finally:
            lease.release()


class ConcatenationTests(StoreCase):
    def test_order_duplicates_and_exact_length(self):
        items = [
            {"rid": "a", "etag": "a-1", "start": 100, "length": 3000},
            {"rid": "b", "etag": "b-1", "start": 7, "length": 2000},
            {"rid": "a", "etag": "a-1", "start": 100, "length": 3000},
        ]
        job, created = self.submit(items=items)
        self.assertTrue(created)
        done = self.wait_finished(job)
        self.assertEqual(done.status, "done")
        self.assertEqual(done.persisted_bytes, 8000)
        product, data = self.download_bytes()
        self.assertEqual(product.version, 1)
        self.assertEqual(product.length, 8000)
        self.assertEqual(
            data,
            render(1, 100, 3000) + render(2, 7, 2000) + render(1, 100, 3000))

    def test_large_product_streams_in_one_mib_reads(self):
        length = 5 * 1024 * 1024 + 123
        job, _ = self.submit(items=[{"rid": "a", "etag": "a-1",
                                     "start": 0, "length": length}])
        done = self.wait_finished(job)
        self.assertEqual(done.status, "done")
        spans = [e - s + 1 for _r, _e, s, e in self.up.fetches]
        self.assertTrue(spans)
        self.assertLessEqual(max(spans), 1024 * 1024)
        product, data = self.download_bytes()
        self.assertEqual(product.length, length)
        self.assertEqual(data, render(1, 0, length))


class IdempotencyTests(StoreCase):
    def test_replay_returns_original_even_after_source_swap(self):
        items = [{"rid": "a", "etag": "a-1", "start": 0, "length": 5000}]
        job, created = self.submit(items=items)
        done = self.wait_finished(job)
        self.up.swap("a", "a-2")
        again, created_again = self.submit(items=items)
        self.assertFalse(created_again)
        self.assertEqual(again.id, job.id)
        self.assertEqual(again.status, "done")
        self.assertEqual(again.result_version, done.result_version)
        # A genuinely different request under the same key conflicts.
        with self.assertRaises(GatewayError) as ctx:
            self.submit(items=[{"rid": "a", "etag": "a-1",
                                "start": 0, "length": 4999}])
        self.assertEqual(ctx.exception.status, 409)

    def test_replay_does_not_validate_sources_again(self):
        items = [{"rid": "a", "etag": "a-1", "start": 0, "length": 5000}]
        job, _ = self.submit(items=items)
        self.wait_finished(job)
        self.up.resources.pop("a")
        again, created = self.submit(items=items)
        self.assertFalse(created)
        self.assertEqual(again.id, job.id)


class ValidationTests(StoreCase):
    def test_stale_base_version_is_rejected(self):
        job, _ = self.submit(items=[{"rid": "a", "etag": "a-1",
                                     "start": 0, "length": 10}])
        self.wait_finished(job)
        with self.assertRaises(GatewayError) as ctx:
            self.submit(key="k2", base=None,
                        items=[{"rid": "a", "etag": "a-1",
                                "start": 0, "length": 10}])
        self.assertEqual(ctx.exception.status, 409)
        with self.assertRaises(GatewayError) as ctx:
            self.submit(key="k3", base=7,
                        items=[{"rid": "a", "etag": "a-1",
                                "start": 0, "length": 10}])
        self.assertEqual(ctx.exception.status, 409)

    def test_wrong_etag_and_overrun_are_rejected(self):
        with self.assertRaises(GatewayError) as ctx:
            self.submit(items=[{"rid": "a", "etag": "wrong",
                                "start": 0, "length": 10}])
        self.assertEqual(ctx.exception.status, 412)
        with self.assertRaises(GatewayError) as ctx:
            self.submit(items=[{"rid": "a", "etag": "a-1",
                                "start": 8 * 1024 * 1024 - 5, "length": 10}])
        self.assertEqual(ctx.exception.status, 422)
        with self.assertRaises(GatewayError) as ctx:
            self.submit(items=[{"rid": "a", "etag": "a-1",
                                "start": 0, "length": 0}])
        self.assertEqual(ctx.exception.status, 400)

    def test_only_one_unfinished_job_per_volume(self):
        self.store.production_pause.arm(0)
        job, _ = self.submit(items=[{"rid": "a", "etag": "a-1",
                                     "start": 0, "length": 2000}])
        deadline = time.time() + 10
        while time.time() < deadline and not self.store.production_pause.entered:
            time.sleep(0.01)
        self.assertTrue(self.store.production_pause.entered)
        with self.assertRaises(GatewayError) as ctx:
            self.submit(key="k2", items=[{"rid": "a", "etag": "a-1",
                                          "start": 0, "length": 10}])
        self.assertEqual(ctx.exception.status, 409)
        self.store.production_pause.disarm()
        self.store.cancel("p", job.id)
        # A different volume of the same project is unaffected.
        job2, created = self.submit(vol="other", key="k3",
                                    items=[{"rid": "a", "etag": "a-1",
                                            "start": 0, "length": 10}])
        self.assertTrue(created)
        self.wait_finished(job2)


class QuotaTests(StoreCase):
    def test_quota_charged_at_acceptance_and_released_on_failure(self):
        self.store.set_quota("p", 5000)
        self.store.production_pause.arm(0)
        job, _ = self.submit(items=[{"rid": "a", "etag": "a-1",
                                     "start": 0, "length": 4000}])
        deadline = time.time() + 10
        while time.time() < deadline and not self.store.production_pause.entered:
            time.sleep(0.01)
        info = self.store.project_info("p")
        self.assertEqual(info["occupied_bytes"], 4000)
        with self.assertRaises(GatewayError) as ctx:
            self.submit(vol="w", key="k2",
                        items=[{"rid": "a", "etag": "a-1",
                                "start": 0, "length": 1001}])
        self.assertEqual(ctx.exception.status, 409)
        # Failure releases the reservation.
        self.up.fail_fetch = True
        self.store.production_pause.disarm()
        failed = self.wait_finished(job)
        self.assertEqual(failed.status, "failed")
        self.assertEqual(self.store.project_info("p")["occupied_bytes"], 0)
        self.assertFalse(os.path.isdir(os.path.join(self.tmp, "data", "staging"))
                         and os.listdir(os.path.join(self.tmp, "data", "staging")))

    def test_replacement_charges_max_of_old_and_new(self):
        self.store.set_quota("p", 6000)
        job, _ = self.submit(items=[{"rid": "a", "etag": "a-1",
                                     "start": 0, "length": 3000}])
        self.wait_finished(job)
        self.store.production_pause.arm(0)
        job2, _ = self.submit(key="k2", base=1,
                              items=[{"rid": "a", "etag": "a-1",
                                      "start": 0, "length": 5000}])
        deadline = time.time() + 10
        while time.time() < deadline and not self.store.production_pause.entered:
            time.sleep(0.01)
        # 5000 (max of old 3000 and pending 5000) occupies the project.
        self.assertEqual(self.store.project_info("p")["occupied_bytes"], 5000)
        with self.assertRaises(GatewayError) as ctx:
            self.submit(vol="w", key="k3",
                        items=[{"rid": "a", "etag": "a-1",
                                "start": 0, "length": 1001}])
        self.assertEqual(ctx.exception.status, 409)
        self.store.production_pause.disarm()
        self.wait_finished(job2)
        # After publication only the new length counts.
        self.assertEqual(self.store.project_info("p")["occupied_bytes"], 5000)

    def test_concurrent_acceptance_never_exceeds_quota(self):
        self.store.set_quota("p", 10000)
        self.store.production_pause.arm(0)
        outcomes: list[str] = []
        barrier = threading.Barrier(8)

        def worker(index: int) -> None:
            barrier.wait()
            try:
                self.submit(vol=f"v{index}", key=f"k{index}",
                            items=[{"rid": "a", "etag": "a-1",
                                    "start": 0, "length": 3000}])
                outcomes.append("accepted")
            except GatewayError as exc:
                outcomes.append(f"rejected:{exc.status}")

        threads = [threading.Thread(target=worker, args=(i,))
                   for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        accepted = outcomes.count("accepted")
        rejected = len(outcomes) - accepted
        self.assertEqual(accepted, 3, outcomes)
        self.assertEqual(rejected, 5, outcomes)
        self.assertLessEqual(self.store.project_info("p")["occupied_bytes"],
                             10000)
        self.store.production_pause.disarm()


class DownloadLeaseTests(StoreCase):
    def test_retired_product_lives_until_last_lease(self):
        job, _ = self.submit(items=[{"rid": "a", "etag": "a-1",
                                     "start": 0, "length": 2000}])
        self.wait_finished(job)
        lease = self.store.open_download("p", "v")
        old = lease.product
        old_path = old.path
        job2, _ = self.submit(key="k2", base=1,
                              items=[{"rid": "a", "etag": "a-1",
                                      "start": 0, "length": 1000}])
        self.wait_finished(job2)
        self.assertTrue(os.path.isfile(old_path),
                        "an in-flight download must keep its bytes")
        new = self.store.open_download("p", "v")
        self.assertEqual(new.product.version, 2)
        new.release()
        self.assertTrue(os.path.isfile(old_path))
        lease.release()
        self.assertFalse(os.path.isfile(old_path),
                         "retired product is reclaimed after the last lease")

    def test_release_is_idempotent(self):
        job, _ = self.submit(items=[{"rid": "a", "etag": "a-1",
                                     "start": 0, "length": 10}])
        self.wait_finished(job)
        lease = self.store.open_download("p", "v")
        lease.release()
        lease.release()


class RestartTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="gw-vol-restart-")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_resume_requests_only_the_unreported_suffix(self):
        up = FakeUpstream()
        up.add("a", "a-1", 8 * 1024 * 1024, 1)
        length = 5 * 1024 * 1024 + 100
        store = VolumeStore(os.path.join(self.tmp, "v.sqlite3"),
                            os.path.join(self.tmp, "data"), up,
                            default_quota=64 * 1024 * 1024, workers=1)
        store.production_pause.arm(3_500_000)
        job, _ = store.submit("p", "v", None, "k1",
                              [{"rid": "a", "etag": "a-1",
                                "start": 0, "length": length}])
        deadline = time.time() + 10
        while time.time() < deadline and not store.production_pause.entered:
            time.sleep(0.01)
        self.assertTrue(store.production_pause.entered)
        before = list(up.fetches)
        persisted = store.get_job("p", job.id).persisted_bytes
        self.assertGreaterEqual(persisted, 3_500_000)
        # Simulate SIGKILL: no orderly close.
        for thread in store._threads:
            thread.join(timeout=0)  # do not stop workers gracefully
        store._conn.close()

        up2 = FakeUpstream()
        up2.add("a", "a-1", 8 * 1024 * 1024, 1)
        store2 = VolumeStore(os.path.join(self.tmp, "v.sqlite3"),
                             os.path.join(self.tmp, "data"), up2,
                             default_quota=64 * 1024 * 1024, workers=1)
        try:
            deadline = time.time() + 20
            while time.time() < deadline:
                current = store2.get_job("p", job.id)
                if not current.active:
                    break
                time.sleep(0.01)
            self.assertEqual(current.status, "done", current.error)
            resumed = list(up2.fetches)
            self.assertTrue(resumed)
            # Nothing already reported durably is requested again.
            self.assertGreaterEqual(min(s for _r, _e, s, _en in resumed),
                                    persisted)
            self.assertFalse(any(e < persisted for _r, _e, _s, e in resumed))
            lease = store2.open_download("p", "v")
            try:
                data = lease.fh.read()
            finally:
                lease.release()
            self.assertEqual(lease.product.length, length)
            self.assertEqual(data, render(1, 0, length))
        finally:
            store2.close()

    def test_publication_survives_without_upstream(self):
        up = FakeUpstream()
        up.add("a", "a-1", 2 * 1024 * 1024, 1)
        store = VolumeStore(os.path.join(self.tmp, "v.sqlite3"),
                            os.path.join(self.tmp, "data"), up,
                            default_quota=64 * 1024 * 1024, workers=1)
        store.publish_pause.arm()
        job, _ = store.submit("p", "v", None, "k1",
                              [{"rid": "a", "etag": "a-1",
                                "start": 0, "length": 2 * 1024 * 1024}])
        deadline = time.time() + 10
        while time.time() < deadline and not store.publish_pause.entered:
            time.sleep(0.01)
        self.assertTrue(store.publish_pause.entered)
        persisted = store.get_job("p", job.id)
        self.assertEqual(persisted.persisted_bytes, persisted.total_bytes)
        store._conn.close()  # abrupt stop, like SIGKILL

        broken = FakeUpstream()  # knows no resources at all
        store2 = VolumeStore(os.path.join(self.tmp, "v.sqlite3"),
                             os.path.join(self.tmp, "data"), broken,
                             default_quota=64 * 1024 * 1024, workers=1)
        try:
            deadline = time.time() + 20
            while time.time() < deadline:
                current = store2.get_job("p", job.id)
                if not current.active:
                    break
                time.sleep(0.01)
            self.assertEqual(current.status, "done", current.error)
            self.assertEqual(broken.fetches, [])
            self.assertEqual(broken.heads, [])
            lease = store2.open_download("p", "v")
            try:
                data = lease.fh.read()
            finally:
                lease.release()
            self.assertEqual(data, render(1, 0, 2 * 1024 * 1024))
        finally:
            store2.close()


class GatewayVolumeIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runtime = os.path.join(ROOT, "runtime",
                                   f"vol-it-{time.strftime('%Y%m%d-%H%M%S')}")
        os.makedirs(cls.runtime, exist_ok=True)
        cls.up, cls.up_port = services.start_service(
            "upstream_sim",
            ["--state-dir", os.path.join(cls.runtime, "upstream")],
            cls.runtime, os.path.join(cls.runtime, "up.log"))
        cls.quota = 64 * 1024 * 1024
        cls.gw, cls.gw_port = services.start_service(
            "gateway",
            ["--upstream-port", str(cls.up_port),
             "--db", os.path.join(cls.runtime, "cache.sqlite3"),
             "--blob-dir", os.path.join(cls.runtime, "blobs"),
             "--volume-db", os.path.join(cls.runtime, "volumes.sqlite3"),
             "--volume-dir", os.path.join(cls.runtime, "volumes"),
             "--project-quota", str(cls.quota)],
            cls.runtime, os.path.join(cls.runtime, "gw.log"))
        httptest.wait_ready("127.0.0.1", cls.up_port)
        httptest.wait_ready("127.0.0.1", cls.gw_port)

    @classmethod
    def tearDownClass(cls):
        services.stop_service(cls.gw)
        services.stop_service(cls.up)

    # ------------------------------------------------------------- helpers
    def up_put(self, rid: str, variant: int, length: int) -> dict:
        r = httptest.post_json("127.0.0.1", self.up_port,
                               f"/control/resources/{rid}",
                               {"variant": variant, "length": length})
        self.assertEqual(r.status, 200, r.body)
        return json.loads(r.body)

    def submit(self, project: str, volume: str, payload: dict):
        r = httptest.post_json(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/volumes/{volume}/productions", payload)
        return r.status, json.loads(r.body)

    def wait_job(self, project: str, job_id: str, timeout: float = 30.0) -> dict:
        deadline = time.time() + timeout
        body: dict = {}
        while time.time() < deadline:
            r = httptest.get("127.0.0.1", self.gw_port,
                             f"/projects/{project}/jobs/{job_id}")
            self.assertEqual(r.status, 200, r.body)
            body = json.loads(r.body)
            if body["state"] not in ("queued", "running"):
                return body
            time.sleep(0.01)
        self.fail(f"job {job_id} did not finish: {body}")

    def download(self, project: str, volume: str, **kwargs):
        return httptest.get("127.0.0.1", self.gw_port,
                            f"/projects/{project}/volumes/{volume}/download",
                            **kwargs)

    def up_fetches(self) -> list[dict]:
        r = httptest.get("127.0.0.1", self.up_port, "/control/log")
        return [e for e in json.loads(r.body)["log"] if e["event"] == "206"]

    # --------------------------------------------------------------- tests
    def test_produce_replace_and_download(self):
        rid = "vol-a"
        v1 = self.up_put(rid, 1, 3 * 1024 * 1024)
        preview = httptest.get("127.0.0.1", self.gw_port, f"/audio/{rid}",
                               {"Range": "bytes=0-99"})
        self.assertEqual(preview.status, 206)  # preview API still works
        self.assertEqual(preview.body, render(1, 0, 100))

        items = [{"rid": rid, "etag": v1["etag"], "start": 0, "length": 150000},
                 {"rid": rid, "etag": v1["etag"], "start": 500000,
                  "length": 250000}]
        status, job = self.submit("proj-produce", "rough", {
            "base_version": None, "request_key": "req-1", "items": items})
        self.assertEqual(status, 202, job)
        done = self.wait_job("proj-produce", job["job_id"])
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["product_version"], 1)
        self.assertEqual(done["persisted_bytes"], 400000)

        d = self.download("proj-produce", "rough")
        self.assertEqual(d.status, 200)
        self.assertEqual(d.header("content-length"), "400000")
        self.assertEqual(d.header("x-product-version"), "1")
        self.assertTrue(d.complete)
        self.assertEqual(d.body,
                         render(1, 0, 150000) + render(1, 500000, 250000))

        # Replace with a larger product built from a new upstream version.
        v2 = self.up_put(rid, 2, 3 * 1024 * 1024)
        status, job2 = self.submit("proj-produce", "rough", {
            "base_version": 1, "request_key": "req-2",
            "items": [{"rid": rid, "etag": v2["etag"], "start": 10,
                       "length": 600000}]})
        self.assertEqual(status, 202, job2)
        done2 = self.wait_job("proj-produce", job2["job_id"])
        self.assertEqual(done2["state"], "done")
        self.assertEqual(done2["product_version"], 2)
        d2 = self.download("proj-produce", "rough")
        self.assertEqual(d2.header("x-product-version"), "2")
        self.assertEqual(d2.header("content-length"), "600000")
        self.assertEqual(d2.body, render(2, 10, 600000))

    def test_download_keeps_its_version_across_replacement(self):
        rid = "vol-slow"
        v1 = self.up_put(rid, 1, 8 * 1024 * 1024)
        length = 6 * 1024 * 1024
        _status, job = self.submit("proj-slow", "slow", {
            "base_version": None, "request_key": "slow-1",
            "items": [{"rid": rid, "etag": v1["etag"], "start": 0,
                       "length": length}]})
        self.assertEqual(self.wait_job("proj-slow", job["job_id"])["state"],
                         "done")
        sock = socket.create_connection(("127.0.0.1", self.gw_port), timeout=20)
        try:
            sock.sendall(
                b"GET /projects/proj-slow/volumes/slow/download HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\nConnection: close\r\n\r\n")
            received = b""
            while b"\r\n\r\n" not in received:
                received += sock.recv(4096)
            head, _, body = received.partition(b"\r\n\r\n")
            headers = {}
            for line in head.split(b"\r\n")[1:]:
                key, _, value = line.partition(b":")
                headers[key.strip().lower()] = value.strip()
            self.assertEqual(headers[b"x-product-version"], b"1")
            # Read only a slice, then swap the volume underneath us.
            while len(body) < 200_000:
                body += sock.recv(65536)
            v2 = self.up_put(rid, 2, 8 * 1024 * 1024)
            status, job2 = self.submit("proj-slow", "slow", {
                "base_version": 1, "request_key": "slow-2",
                "items": [{"rid": rid, "etag": v2["etag"], "start": 0,
                           "length": 1024 * 1024}]})
            self.assertEqual(status, 202, job2)
            self.assertEqual(self.wait_job("proj-slow", job2["job_id"])["state"],
                             "done")
            # The replacement is live for *new* downloads...
            fresh = self.download("proj-slow", "slow")
            self.assertEqual(fresh.header("x-product-version"), "2")
            self.assertEqual(fresh.body, render(2, 0, 1024 * 1024))
            # ...while the old transfer still finishes with its own bytes.
            while True:
                chunk = sock.recv(1 << 20)
                if not chunk:
                    break
                body += chunk
            self.assertEqual(len(body), length)
            self.assertEqual(body, render(1, 0, length))
        finally:
            sock.close()

    def test_crash_resume_and_quota_via_http(self):
        rid = "vol-crash"
        v1 = self.up_put(rid, 1, 8 * 1024 * 1024)
        length = 5 * 1024 * 1024 + 77
        r = httptest.post_json("127.0.0.1", self.gw_port,
                               "/control/production-pause",
                               {"after_bytes": 3_300_000})
        self.assertEqual(r.status, 200)
        status, job = self.submit("proj-crash", "crash", {
            "base_version": None, "request_key": "crash-1",
            "items": [{"rid": rid, "etag": v1["etag"], "start": 0,
                       "length": length}]})
        self.assertEqual(status, 202, job)
        deadline = time.time() + 20
        while time.time() < deadline:
            r = httptest.get("127.0.0.1", self.gw_port,
                             "/control/production-pause")
            if json.loads(r.body)["reached"]:
                break
            time.sleep(0.01)
        self.assertTrue(json.loads(r.body)["reached"])
        before = {tuple(e["range"]) for e in self.up_fetches()}
        state = httptest.get("127.0.0.1", self.gw_port,
                             f"/projects/proj-crash/jobs/{job['job_id']}")
        persisted = json.loads(state.body)["persisted_bytes"]
        self.assertGreaterEqual(persisted, 3_300_000)
        info = json.loads(httptest.get("127.0.0.1", self.gw_port,
                                       "/projects/proj-crash/volumes").body)
        self.assertEqual(info["occupied_bytes"], length)

        services.kill_hard(type(self).gw)
        type(self).gw, type(self).gw_port = services.start_service(
            "gateway",
            ["--upstream-port", str(self.up_port),
             "--db", os.path.join(self.runtime, "cache.sqlite3"),
             "--blob-dir", os.path.join(self.runtime, "blobs"),
             "--volume-db", os.path.join(self.runtime, "volumes.sqlite3"),
             "--volume-dir", os.path.join(self.runtime, "volumes"),
             "--project-quota", str(self.quota)],
            self.runtime, os.path.join(self.runtime, "gw-restart.log"))
        httptest.wait_ready("127.0.0.1", self.gw_port)
        done = self.wait_job("proj-crash", job["job_id"])
        self.assertEqual(done["state"], "done", done)
        self.assertEqual(done["product_version"], 1)
        after = {tuple(e["range"]) for e in self.up_fetches()}
        resumed = after - before
        self.assertTrue(resumed)
        self.assertGreaterEqual(min(s for s, _e in resumed), persisted)
        d = self.download("proj-crash", "crash")
        self.assertEqual(d.header("content-length"), str(length))
        self.assertEqual(d.body, render(1, 0, length))

    def test_rejections_and_cancel(self):
        rid = "vol-rej"
        v1 = self.up_put(rid, 1, 1024 * 1024)
        status, job = self.submit("proj-rej", "rej", {
            "base_version": None, "request_key": "rej-1",
            "items": [{"rid": rid, "etag": v1["etag"], "start": 0,
                       "length": 1000}]})
        self.assertEqual(status, 202)
        self.assertEqual(self.wait_job("proj-rej", job["job_id"])["state"],
                         "done")

        bad = httptest.post_json(
            "127.0.0.1", self.gw_port,
            "/projects/proj-rej/volumes/rej/productions",
            {"base_version": None, "request_key": "rej-2",
             "items": [{"rid": rid, "etag": v1["etag"], "start": 0,
                        "length": 10}]})
        self.assertEqual(bad.status, 409, bad.body)
        wrong_etag = httptest.post_json(
            "127.0.0.1", self.gw_port,
            "/projects/proj-rej/volumes/rej/productions",
            {"base_version": 1, "request_key": "rej-3",
             "items": [{"rid": rid, "etag": "not-current", "start": 0,
                        "length": 10}]})
        self.assertEqual(wrong_etag.status, 412, wrong_etag.body)

        httptest.post_json("127.0.0.1", self.gw_port,
                           "/control/production-pause", {"after_bytes": 0})
        status, pending = self.submit("proj-rej", "rej", {
            "base_version": 1, "request_key": "rej-4",
            "items": [{"rid": rid, "etag": v1["etag"], "start": 0,
                       "length": 700000}]})
        self.assertEqual(status, 202)
        deadline = time.time() + 10
        while time.time() < deadline:
            r = httptest.get("127.0.0.1", self.gw_port,
                             "/control/production-pause")
            if json.loads(r.body)["reached"]:
                break
            time.sleep(0.01)
        c = httptest.post_json(
            "127.0.0.1", self.gw_port,
            f"/projects/proj-rej/jobs/{pending['job_id']}/cancel", {})
        self.assertEqual(c.status, 200)
        self.assertEqual(json.loads(c.body)["state"], "cancelled")
        httptest.delete("127.0.0.1", self.gw_port, "/control/production-pause")
        d = self.download("proj-rej", "rej")
        self.assertEqual(d.header("x-product-version"), "1")
        self.assertEqual(len(d.body), 1000)
        info = json.loads(httptest.get("127.0.0.1", self.gw_port,
                                       "/projects/proj-rej/volumes").body)
        self.assertEqual(info["occupied_bytes"], 1000)
        c = httptest.post_json(
            "127.0.0.1", self.gw_port,
            f"/projects/proj-rej/jobs/{job['job_id']}/cancel", {})
        self.assertEqual(c.status, 409)

    def test_item_outside_current_version_is_rejected_before_acceptance(self):
        rid = "vol-range"
        v1 = self.up_put(rid, 1, 5000)
        status, body = self.submit("proj-range", "range", {
            "base_version": None, "request_key": "range-1",
            "items": [{"rid": rid, "etag": v1["etag"], "start": 4000,
                       "length": 2000}]})
        self.assertEqual(status, 422, body)
        info = json.loads(httptest.get("127.0.0.1", self.gw_port,
                                       "/projects/proj-range/volumes").body)
        self.assertEqual(info["occupied_bytes"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
