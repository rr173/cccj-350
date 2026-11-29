#!/usr/bin/env python3
"""Unit and integration tests for project-level delivery packages.

The unit layer drives :class:`VolumeStore` directly with a deterministic fake
upstream.  The HTTP layer starts the real simulator and gateway and proves what
an external reviewer actually receives: fixed manifest versions across volume
replacement, partial-transfer retry, recall interruption/revocation and a
SIGKILL restart.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import sys
import tempfile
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
    def __init__(self):
        self.resources: dict[str, tuple[str, int, int]] = {}

    def add(self, rid, etag, length, variant):
        self.resources[rid] = (etag, length, variant)

    def swap(self, rid, etag):
        _old, length, variant = self.resources[rid]
        self.resources[rid] = (etag, length, variant)

    def head(self, rid):
        if rid not in self.resources:
            raise UpstreamNotFound(rid)
        etag, length, _ = self.resources[rid]
        return ResourceMeta(rid, etag, length, "audio/x-raw")

    def fetch(self, rid, etag, start, end, sink):
        cur_etag, length, variant = self.resources[rid]
        if etag != cur_etag:
            raise PreconditionFailed(cur_etag)
        if end >= length:
            raise AssertionError("fake read beyond the resource")
        data = render(variant, start, end - start + 1)
        sink.write(data)
        return len(data)


class PackageStoreCase(unittest.TestCase):
    PROJECT = "p"

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="gw-pkg-")
        self.up = FakeUpstream()
        self.up.add("a", "a-1", 8 * 1024 * 1024, 1)
        self.up.add("b", "b-1", 4 * 1024 * 1024, 2)
        self.store = self.new_store()

    def tearDown(self):
        try:
            self.store.close()
        finally:
            shutil.rmtree(self.tmp, ignore_errors=True)

    def new_store(self) -> VolumeStore:
        return VolumeStore(
            os.path.join(self.tmp, "v.sqlite3"),
            os.path.join(self.tmp, "data"), self.up,
            default_quota=64 * 1024 * 1024, workers=2)

    def reopen(self):
        """Restart against the same durable state, with a fresh upstream."""
        self.store.close()
        up2 = FakeUpstream()
        up2.resources = dict(self.up.resources)
        self.up = up2
        self.store = self.new_store()

    # ---------------------------------------------------------------- helpers
    def produce(self, volume, start, length, rid="a", etag="a-1", base=None,
                key=None, project=None):
        project = project or self.PROJECT
        key = key or f"k-{volume}-{time.time_ns()}"
        job, created = self.store.submit(
            project, volume, base, key,
            [{"rid": rid, "etag": etag, "start": start, "length": length}])
        self.assertTrue(created)
        deadline = time.time() + 20
        while time.time() < deadline:
            current = self.store.get_job(project, job.id)
            if not current.active:
                self.assertEqual(current.status, "done", current.error)
                return current
            time.sleep(0.005)
        self.fail(f"job {job.id} never finished")

    def draft(self, name, volumes, key=None, project=None):
        view, created = self.store.create_package(
            project or self.PROJECT, name, key or f"pk-{name}-{time.time_ns()}",
            volumes)
        return view, created

    def read_item(self, name, volume, deliverer="alice", limit=None,
                  project=None):
        lease = self.store.open_package_item(
            project or self.PROJECT, name, volume, deliverer)
        try:
            data = lease.fh.read() if limit is None else lease.fh.read(limit)
            lease.sent = len(data)
            lease.delivery_completed = (
                limit is None and len(data) == lease.product.length and
                not self.store.transfer_hits_recall(
                    project or self.PROJECT, lease.items))
        finally:
            record = self.store.finish_package_download(lease)
            lease.release()
        return data, record


class DraftTests(PackageStoreCase):
    def test_draft_add_remove_and_view(self):
        self.produce("v1", 0, 1000)
        self.produce("v2", 100, 2000)
        view, created = self.draft("pkg", ["v1"])
        self.assertTrue(created)
        self.assertEqual(view["state"], "draft")
        self.assertEqual([i["volume"] for i in view["items"]], ["v1"])
        # Draft items are not pinned: they only show the current version.
        self.assertFalse(view["items"][0]["pinned"])
        self.assertEqual(view["items"][0]["product_version"], 1)
        view = self.store.add_package_volumes(
            self.PROJECT, "pkg", ["v2", "v1"])
        self.assertEqual([i["volume"] for i in view["items"]], ["v1", "v2"])
        view = self.store.remove_package_volume(self.PROJECT, "pkg", "v1")
        self.assertEqual([i["volume"] for i in view["items"]], ["v2"])
        with self.assertRaises(GatewayError) as ctx:
            self.store.remove_package_volume(self.PROJECT, "pkg", "v1")
        self.assertEqual(ctx.exception.status, 404)

    def test_unknown_volume_is_rejected(self):
        with self.assertRaises(GatewayError) as ctx:
            self.draft("pkg", ["nope"])
        self.assertEqual(ctx.exception.status, 404)

    def test_idempotent_creation_and_conflict(self):
        self.produce("v1", 0, 1000)
        view, created = self.store.create_package("p", "pkg", "key-1", ["v1"])
        self.assertTrue(created)
        # Same key + same content returns the same package (still a draft).
        again, created_again = self.store.create_package(
            "p", "pkg", "key-1", ["v1"])
        self.assertFalse(created_again)
        self.assertEqual(again["package_id"], view["package_id"])
        # Same key but different content is a conflict.
        with self.assertRaises(GatewayError) as ctx:
            self.store.create_package("p", "pkg", "key-1", [])
        self.assertEqual(ctx.exception.status, 409)
        # Same name with a fresh key conflicts on uniqueness.
        with self.assertRaises(GatewayError) as ctx:
            self.store.create_package("p", "pkg", "key-2", ["v1"])
        self.assertEqual(ctx.exception.status, 409)

    def test_replay_returns_original_after_sealing(self):
        self.produce("v1", 0, 1000)
        view, _ = self.store.create_package("p", "pkg", "key-1", ["v1"])
        sealed = self.store.seal_package("p", "pkg")
        self.assertEqual(sealed["state"], "sealed")
        self.produce("v1", 5000, 700, base=1)
        again, created = self.store.create_package("p", "pkg", "key-1", ["v1"])
        self.assertFalse(created)
        self.assertEqual(again["state"], "sealed")
        self.assertEqual(again["items"], sealed["items"])


class SealingTests(PackageStoreCase):
    def test_seal_pins_current_versions_and_blocks_further_edits(self):
        self.produce("v1", 0, 1000)
        self.produce("v2", 10, 2000)
        self.draft("pkg", ["v1", "v2"])
        sealed = self.store.seal_package(self.PROJECT, "pkg")
        self.assertEqual(sealed["state"], "sealed")
        self.assertTrue(all(i["pinned"] for i in sealed["items"]))
        self.assertEqual(
            [(i["volume"], i["product_version"], i["length"])
             for i in sealed["items"]],
            [("v1", 1, 1000), ("v2", 1, 2000)])
        # Sealing is idempotent and never re-pins.
        self.produce("v1", 0, 1000, base=1, key="replace")
        again = self.store.seal_package(self.PROJECT, "pkg")
        self.assertEqual(again["items"], sealed["items"])
        with self.assertRaises(GatewayError) as ctx:
            self.store.add_package_volumes(self.PROJECT, "pkg", ["v1"])
        self.assertEqual(ctx.exception.status, 409)
        with self.assertRaises(GatewayError) as ctx:
            self.store.remove_package_volume(self.PROJECT, "pkg", "v1")
        self.assertEqual(ctx.exception.status, 409)

    def test_seal_requires_every_volume_published(self):
        self.produce("v1", 0, 1000)
        # A volume with an accepted but unfinished job exists, yet has no
        # published product, so the package cannot be sealed.
        self.store.production_pause.arm(0)
        self.store.submit("p", "v2", None, "s-2",
                          [{"rid": "a", "etag": "a-1", "start": 0,
                            "length": 5000}])
        deadline = time.time() + 10
        while time.time() < deadline:
            if self.store.production_pause.entered:
                break
            time.sleep(0.005)
        self.assertTrue(self.store.production_pause.entered)
        self.assertIsNone(self.store.product_status("p", "v2"))
        view, _ = self.draft("pkg", ["v1", "v2"])
        self.assertIsNone(view["items"][1]["product_version"])
        with self.assertRaises(GatewayError) as ctx:
            self.store.seal_package("p", "pkg")
        self.assertEqual(ctx.exception.status, 409)
        self.store.production_pause.disarm()

    def test_seal_refuses_recalled_volume_and_names_rule(self):
        self.produce("v1", 0, 2000)
        rule = self.store.register_recall(
            "p", {"rid": "a", "etag": "a-1", "start": 100, "length": 100})
        self.draft("pkg", ["v1"])
        with self.assertRaises(GatewayError) as ctx:
            self.store.seal_package("p", "pkg")
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.extra_headers["X-Recall-Rules"], rule.id)
        self.assertEqual(self.store.get_package("p", "pkg")["state"], "draft")


class ManifestImmutabilityTests(PackageStoreCase):
    def test_replacement_and_swap_do_not_change_sealed_bytes(self):
        self.produce("v1", 0, 1500)
        self.draft("pkg", ["v1"])
        sealed = self.store.seal_package("p", "pkg")
        pinned_version = sealed["items"][0]["product_version"]
        # Replace the volume (new product version) and swap the source.
        self.produce("v1", 5000, 900, base=1, key="rep")
        self.up.swap("a", "a-2")
        for _ in range(5):
            data, record = self.read_item("pkg", "v1")
            self.assertEqual(data, render(1, 0, 1500))
            self.assertTrue(record.completed)
        # The volume's own download now serves the new version.
        lease = self.store.open_download("p", "v1")
        try:
            self.assertEqual(lease.product.version, pinned_version + 1)
            self.assertEqual(lease.fh.read(), render(1, 5000, 900))
        finally:
            lease.release()
        # The sealed manifest is untouched.
        view = self.store.get_package("p", "pkg")
        self.assertEqual(view["items"], sealed["items"])

    def test_pinned_product_survives_restart(self):
        self.produce("v1", 0, 1200)
        self.draft("pkg", ["v1"])
        self.store.seal_package("p", "pkg")
        self.produce("v1", 0, 800, base=1, key="rep")
        self.reopen()
        data, _ = self.read_item("pkg", "v1")
        self.assertEqual(data, render(1, 0, 1200))
        view = self.store.get_package("p", "pkg")
        self.assertEqual(view["items"][0]["product_version"], 1)

    def test_recall_is_judged_against_pinned_bytes_not_current_version(self):
        self.produce("v1", 0, 1000)
        self.draft("pkg", ["v1"])
        self.store.seal_package("p", "pkg")
        # Replace the volume so the *current* version no longer covers the
        # pinned range 0..1000.
        self.produce("v1", 5000, 500, base=1, key="rep")
        # A rule on the replaced version's range does not touch the pin.
        neutral = self.store.register_recall(
            "p", {"rid": "a", "etag": "a-1", "start": 5000, "length": 10})
        data, record = self.read_item("pkg", "v1")
        self.assertEqual(data, render(1, 0, 1000))
        self.assertTrue(record.completed)
        self.store.revoke_recall("p", neutral.id)
        # A rule on the pinned range blocks the item even though the volume's
        # current version is a different, clean product.
        pinned_rule = self.store.register_recall(
            "p", {"rid": "a", "etag": "a-1", "start": 999, "length": 1})
        self.assertEqual(
            self.store.get_package("p", "pkg")["recall"]["affected_volumes"],
            ["v1"])
        with self.assertRaises(GatewayError) as ctx:
            self.store.open_package_item("p", "pkg", "v1", "alice")
        self.assertEqual(ctx.exception.status, 409)


class DeliveryTests(PackageStoreCase):
    def test_claim_is_idempotent_per_deliverer(self):
        self.produce("v1", 0, 1000)
        self.produce("v2", 0, 1000, rid="b", etag="b-1")
        self.draft("pkg", ["v1", "v2"])
        self.store.seal_package("p", "pkg")
        first = self.store.claim_package("p", "pkg", "alice")
        ids1 = {i["volume"]: i["delivery"]["delivery_id"]
                for i in first["items"]}
        again = self.store.claim_package("p", "pkg", "alice")
        ids2 = {i["volume"]: i["delivery"]["delivery_id"]
                for i in again["items"]}
        self.assertEqual(ids1, ids2)
        self.assertTrue(all(i["delivery"]["attempts"] == 2
                            for i in again["items"]))
        # A second deliverer gets an independent set of records.
        bob = self.store.claim_package("p", "pkg", "bob")
        for item in bob["items"]:
            self.assertNotEqual(item["delivery"]["delivery_id"],
                                ids1[item["volume"]])

    def test_draft_cannot_be_claimed(self):
        self.produce("v1", 0, 1000)
        self.draft("pkg", ["v1"])
        with self.assertRaises(GatewayError) as ctx:
            self.store.claim_package("p", "pkg", "alice")
        self.assertEqual(ctx.exception.status, 409)

    def test_partial_transfer_is_pending_and_retry_completes_same_record(
            self):
        self.produce("v1", 0, 3000)
        self.produce("v2", 0, 1000, rid="b", etag="b-1")
        self.draft("pkg", ["v1", "v2"])
        self.store.seal_package("p", "pkg")
        self.store.claim_package("p", "pkg", "alice")
        # First attempt stops after 1000 bytes.
        _data, record = self.read_item("pkg", "v1", limit=1000)
        self.assertFalse(record.completed)
        self.assertEqual(record.state, "pending")
        self.assertEqual(record.bytes_sent, 1000)
        first_id = record.id
        status = self.store.package_deliveries("p", "pkg", "alice")
        self.assertEqual(sorted(status["pending_items"]), ["v1", "v2"])
        self.assertEqual(status["completed_items"], [])
        # Retry: same record id, now complete.
        data, record2 = self.read_item("pkg", "v1")
        self.assertEqual(record2.id, first_id)
        self.assertTrue(record2.completed)
        self.assertEqual(data, render(1, 0, 3000))
        status = self.store.package_deliveries("p", "pkg", "alice")
        self.assertEqual(status["pending_items"], ["v2"])
        self.assertEqual(status["completed_items"], ["v1"])
        # Package is still sealed until every item is done.
        self.assertEqual(self.store.get_package("p", "pkg")["state"], "sealed")
        self.read_item("pkg", "v2")
        view = self.store.get_package("p", "pkg")
        self.assertEqual(view["state"], "completed")
        self.assertIsNotNone(view["completed_at"])

    def test_successful_reads_mark_delivery(self):
        self.produce("v1", 0, 1000)
        self.draft("pkg", ["v1"])
        self.store.seal_package("p", "pkg")
        _data, record = self.read_item("pkg", "v1")
        self.assertTrue(record.completed)
        self.assertEqual(record.bytes_sent, 1000)


class RecallTests(PackageStoreCase):
    def test_recall_marks_affected_items_and_keeps_others(self):
        self.produce("v1", 0, 1000)
        self.produce("v2", 0, 1000, rid="b", etag="b-1")
        self.draft("pkg", ["v1", "v2"])
        self.store.seal_package("p", "pkg")
        self.store.claim_package("p", "pkg", "alice")
        self.read_item("pkg", "v2")
        rule = self.store.register_recall(
            "p", {"rid": "a", "etag": "a-1", "start": 10, "length": 10})
        view = self.store.get_package("p", "pkg", "alice")
        self.assertEqual(view["recall"]["affected_volumes"], ["v1"])
        self.assertEqual(view["recall"]["rule_ids"], [rule.id])
        self.assertEqual(view["completed_items"], ["v2"])
        with self.assertRaises(GatewayError) as ctx:
            self.store.open_package_item("p", "pkg", "v1", "alice")
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.extra_headers["X-Recall-Rules"], rule.id)
        # The unaffected item still streams.
        data, _ = self.read_item("pkg", "v2")
        self.assertEqual(data, render(2, 0, 1000))
        # Revoking restores the item; the completed record is untouched.
        self.store.revoke_recall("p", rule.id)
        data2, record = self.read_item("pkg", "v1")
        self.assertEqual(data2, render(1, 0, 1000))
        self.assertTrue(record.completed)
        status = self.store.package_deliveries("p", "pkg", "alice")
        self.assertEqual(status["completed_items"], ["v1", "v2"])
        self.assertEqual(self.store.get_package("p", "pkg")["state"],
                         "completed")

    def test_revocation_never_completes_or_replaces_an_interrupted_item(
            self):
        self.produce("v1", 0, 2000)
        self.draft("pkg", ["v1"])
        self.store.seal_package("p", "pkg")
        lease = self.store.open_package_item("p", "pkg", "v1", "alice")
        # Simulate a recall that stops the stream after 500 bytes.
        rule = self.store.register_recall(
            "p", {"rid": "a", "etag": "a-1", "start": 0, "length": 10})
        data = lease.fh.read(500)
        lease.sent = len(data)
        lease.delivery_completed = False
        record = self.store.finish_package_download(lease)
        lease.release()
        self.assertFalse(record.completed)
        self.store.revoke_recall("p", rule.id)
        # Revocation neither flips the record nor re-pins a new version.
        status = self.store.package_deliveries("p", "pkg", "alice")
        self.assertEqual(status["completed_items"], [])
        record_after = self.store.package_deliveries(
            "p", "pkg", "alice")["items"][0]["delivery"]
        self.assertFalse(record_after["completed"])
        self.assertEqual(self.store.get_package("p", "pkg")["state"], "sealed")


class RestartPersistenceTests(PackageStoreCase):
    def test_package_state_deliveries_and_recall_survive_restart(self):
        self.produce("v1", 0, 1000)
        self.produce("v2", 0, 1500, rid="b", etag="b-1")
        self.draft("pkg", ["v1", "v2"])
        self.store.seal_package("p", "pkg")
        self.store.claim_package("p", "pkg", "alice")
        _data, record = self.read_item("pkg", "v1", limit=300)
        self.assertFalse(record.completed)
        rule = self.store.register_recall(
            "p", {"rid": "b", "etag": "b-1", "start": 5, "length": 5})
        self.reopen()
        view = self.store.get_package("p", "pkg", "alice")
        self.assertEqual(view["state"], "sealed")
        self.assertEqual(
            [(i["volume"], i["product_version"], i["length"])
             for i in view["items"]],
            [("v1", 1, 1000), ("v2", 1, 1500)])
        self.assertEqual(view["recall"]["rule_ids"], [rule.id])
        self.assertEqual(view["pending_items"], ["v1", "v2"])
        status = self.store.package_deliveries("p", "pkg", "alice")
        self.assertEqual(status["items"][0]["delivery"]["bytes_sent"], 300)
        # Finish both items after the restart; the record id and pin hold.
        data, record2 = self.read_item("pkg", "v1")
        self.assertEqual(record2.id, record.id)
        self.assertEqual(data, render(1, 0, 1000))
        with self.assertRaises(GatewayError):
            self.store.open_package_item("p", "pkg", "v2", "alice")
        self.store.revoke_recall("p", rule.id)
        self.read_item("pkg", "v2")
        self.assertEqual(self.store.get_package("p", "pkg")["state"],
                         "completed")


class GatewayPackageIntegrationTests(unittest.TestCase):
    """End-to-end: what an external reviewer receives over HTTP."""

    @classmethod
    def setUpClass(cls):
        cls.runtime = tempfile.mkdtemp(prefix="gw-pkg-it-")
        cls.up, cls.up_port = services.start_service(
            "upstream_sim",
            ["--state-dir", os.path.join(cls.runtime, "upstream")],
            cls.runtime, os.path.join(cls.runtime, "up.log"))
        cls.gw, cls.gw_port = services.start_service(
            "gateway",
            ["--upstream-port", str(cls.up_port),
             "--db", os.path.join(cls.runtime, "cache.sqlite3"),
             "--blob-dir", os.path.join(cls.runtime, "blobs"),
             "--volume-db", os.path.join(cls.runtime, "volumes.sqlite3"),
             "--volume-dir", os.path.join(cls.runtime, "volumes"),
             "--project-quota", str(64 * 1024 * 1024)],
            cls.runtime, os.path.join(cls.runtime, "gw.log"))
        httptest.wait_ready("127.0.0.1", cls.up_port)
        httptest.wait_ready("127.0.0.1", cls.gw_port)

    @classmethod
    def tearDownClass(cls):
        services.stop_service(cls.gw)
        services.stop_service(cls.up)
        shutil.rmtree(cls.runtime, ignore_errors=True)

    def setUp(self):
        self._clear_pauses()
        self.addCleanup(self._clear_pauses)

    def _clear_pauses(self):
        for hook in ("/control/production-pause", "/control/publish-pause"):
            try:
                httptest.delete("127.0.0.1", self.gw_port, hook)
            except ConnectionError:
                pass

    # ---------------------------------------------------------------- helpers
    def up_put(self, rid, variant, length):
        r = httptest.post_json("127.0.0.1", self.up_port,
                               f"/control/resources/{rid}",
                               {"variant": variant, "length": length})
        self.assertEqual(r.status, 200, r.body)
        return json.loads(r.body)

    def produce(self, project, volume, rid, etag, start, length, base=None,
                key=None):
        r = httptest.post_json(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/volumes/{volume}/productions",
            {"base_version": base, "request_key": key or f"{volume}-{start}",
             "items": [{"rid": rid, "etag": etag, "start": start,
                        "length": length}]})
        self.assertEqual(r.status, 202, r.body)
        body = json.loads(r.body)
        deadline = time.time() + 30
        while time.time() < deadline:
            s = httptest.get("127.0.0.1", self.gw_port,
                             f"/projects/{project}/jobs/{body['job_id']}")
            job = json.loads(s.body)
            if job["state"] not in ("queued", "running"):
                self.assertEqual(job["state"], "done", job)
                return job
            time.sleep(0.01)
        self.fail(f"job {body['job_id']} never finished")

    def create_package(self, project, name, key, volumes):
        r = httptest.post_json(
            "127.0.0.1", self.gw_port, f"/projects/{project}/packages/{name}",
            {"request_key": key, "volumes": volumes})
        return r.status, json.loads(r.body)

    def package(self, project, name, deliverer=None):
        path = f"/projects/{project}/packages/{name}"
        if deliverer:
            path += f"?deliverer={deliverer}"
        r = httptest.get("127.0.0.1", self.gw_port, path)
        self.assertEqual(r.status, 200, r.body)
        return json.loads(r.body)

    def seal(self, project, name):
        r = httptest.post_json(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/packages/{name}/seal", {})
        return r.status, json.loads(r.body)

    def claim(self, project, name, deliverer):
        r = httptest.post_json(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/packages/{name}/claim",
            {"deliverer": deliverer})
        return r.status, json.loads(r.body)

    def item(self, project, name, volume, deliverer, **kw):
        return httptest.get(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/packages/{name}/items/{volume}"
            f"?deliverer={deliverer}", **kw)

    def deliveries(self, project, name, deliverer):
        r = httptest.get(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/packages/{name}/deliveries"
            f"?deliverer={deliverer}")
        self.assertEqual(r.status, 200, r.body)
        return json.loads(r.body)

    def restart(self):
        services.kill_hard(type(self).gw)
        type(self).gw, type(self).gw_port = services.start_service(
            "gateway",
            ["--upstream-port", str(self.up_port),
             "--db", os.path.join(self.runtime, "cache.sqlite3"),
             "--blob-dir", os.path.join(self.runtime, "blobs"),
             "--volume-db", os.path.join(self.runtime, "volumes.sqlite3"),
             "--volume-dir", os.path.join(self.runtime, "volumes"),
             "--project-quota", str(64 * 1024 * 1024)],
            self.runtime, os.path.join(self.runtime, "gw-restart.log"))
        httptest.wait_ready("127.0.0.1", self.gw_port)

    def wait_delivery(self, project, name, deliverer, volume, completed,
                      timeout=5.0):
        """Poll one delivery record: the response finalizer commits after the
        last body byte has already reached the client."""
        deadline = time.time() + timeout
        row = {}
        while time.time() < deadline:
            status = self.deliveries(project, name, deliverer)
            row = next(i for i in status["items"] if i["volume"] == volume)
            if row["delivery"]["completed"] is completed:
                return row
            time.sleep(0.01)
        self.fail(f"delivery for {volume!r} never reached completed="
                  f"{completed}: {row}")

    def wait_package_state(self, project, name, state, timeout=5.0):
        """Poll: the last body byte can reach the client just before the
        server-side response finalizer commits the delivery record."""
        deadline = time.time() + timeout
        view = {}
        while time.time() < deadline:
            view = self.package(project, name)
            if view["state"] == state:
                return view
            time.sleep(0.01)
        self.fail(f"package {name!r} never reached {state!r}: {view}")

    def interrupted_read(self, project, name, volume, deliverer,
                         keep=200_000):
        """Read a modest prefix of a large item, then close the socket hard.

        The body must be large enough that the server cannot finish writing it
        into the socket buffer before we hang up; closing with a zero SO_LINGER
        sends RST so no ``Connection: close`` EOF can masquerade as a clean
        end.  Returns the bytes actually received.
        """
        import socket
        sock = socket.create_connection(("127.0.0.1", self.gw_port),
                                        timeout=20)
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
            sock.close()  # RST: the response never reaches its final byte
        return received.split(b"\r\n\r\n", 1)[1]

    # ------------------------------------------------------------------ tests
    def test_lifecycle_versions_are_fixed_across_replacement(self):
        project = "pkg-life"
        rid = "pkg-life-raw"
        v1 = self.up_put(rid, 1, 2 * 1024 * 1024)
        etag1 = v1["etag"]
        self.produce(project, "opening", rid, etag1, 0, 400_000, key="pl-1")
        self.produce(project, "closing", rid, etag1, 800_000, 200_000,
                     key="pl-2")

        status, view = self.create_package(
            project, "handover", "pkg-req-1", ["opening", "closing"])
        self.assertEqual(status, 201, view)
        self.assertEqual(view["state"], "draft")
        # Replay returns the same draft; different content conflicts.
        again_status, again = self.create_package(
            project, "handover", "pkg-req-1", ["opening", "closing"])
        self.assertEqual(again_status, 200, again)
        self.assertEqual(again["package_id"], view["package_id"])
        conflict_status, _ = self.create_package(
            project, "handover", "pkg-req-1", ["opening"])
        self.assertEqual(conflict_status, 409)

        seal_status, sealed = self.seal(project, "handover")
        self.assertEqual(seal_status, 200, sealed)
        self.assertEqual(sealed["state"], "sealed")
        pinned = {i["volume"]: i["product_version"] for i in sealed["items"]}
        self.assertEqual(pinned, {"opening": 1, "closing": 1})

        # Replace BOTH volumes and swap the source underneath them.
        v2 = self.up_put(rid, 2, 2 * 1024 * 1024)
        self.produce(project, "opening", rid, v2["etag"], 0, 100_000,
                     base=1, key="pl-3")
        self.produce(project, "closing", rid, v2["etag"], 10_000, 50_000,
                     base=1, key="pl-4")
        # The package manifest is untouched and still names version 1.
        view = self.package(project, "handover")
        self.assertEqual(
            [(i["volume"], i["product_version"], i["length"])
             for i in view["items"]],
            [("opening", 1, 400_000), ("closing", 1, 200_000)])
        self.assertEqual(view["items"], sealed["items"])

        self.assertEqual(self.claim(project, "handover", "reviewer")[0], 200)
        for volume, start, length in (("opening", 0, 400_000),
                                      ("closing", 800_000, 200_000)):
            r = self.item(project, "handover", volume, "reviewer",
                          read_limit=8 * 1024 * 1024)
            self.assertEqual(r.status, 200, r.body[:200])
            self.assertEqual(r.header("x-product-version"), "1")
            self.assertEqual(r.header("content-length"), str(length))
            self.assertTrue(r.complete)
            self.assertEqual(r.body, render(1, start, length))
        status = self.deliveries(project, "handover", "reviewer")
        self.assertEqual(status["completed_items"], ["opening", "closing"])
        self.wait_package_state(project, "handover", "completed")
        # The ordinary volume download follows the replacement to version 2.
        d = httptest.get("127.0.0.1", self.gw_port,
                         f"/projects/{project}/volumes/opening/download")
        self.assertEqual(d.header("x-product-version"), "2")
        self.assertEqual(d.body, render(2, 0, 100_000))

    def test_partial_transfer_reconnects_to_same_delivery(self):
        project = "pkg-partial"
        rid = "pkg-partial-raw"
        # A body big enough that the server cannot finish it into the socket
        # buffer before the client hangs up, so the interruption is real.
        etag = self.up_put(rid, 1, 6 * 1024 * 1024)["etag"]
        big = 5 * 1024 * 1024
        self.produce(project, "one", rid, etag, 0, big, key="pp-1")
        self.produce(project, "two", rid, etag, 0, 300_000, key="pp-2")
        self.create_package(project, "set", "pp-req", ["one", "two"])
        self.seal(project, "set")
        self.claim(project, "set", "reviewer")
        # Read a prefix, then reset the connection: the transfer is
        # interrupted and must stay pending.
        self.interrupted_read(project, "set", "one", "reviewer",
                              keep=200_000)
        row = self.wait_delivery(project, "set", "reviewer", "one",
                                 completed=False)
        delivery_id = row["delivery"]["delivery_id"]
        self.assertLess(row["delivery"]["bytes_sent"], big)
        status = self.deliveries(project, "set", "reviewer")
        self.assertEqual(status["completed_items"], [])
        # Retry: same delivery record, complete body, now delivered.
        retry = self.item(project, "set", "one", "reviewer",
                          read_limit=8 * 1024 * 1024)
        self.assertEqual(retry.header("x-delivery-id"), delivery_id)
        self.assertTrue(retry.complete)
        self.assertEqual(retry.body, render(1, 0, big))
        self.wait_delivery(project, "set", "reviewer", "one", completed=True)
        status = self.deliveries(project, "set", "reviewer")
        self.assertEqual(status["completed_items"], ["one"])
        self.assertEqual(status["pending_items"], ["two"])
        self.assertEqual(self.package(project, "set")["state"], "sealed")
        self.item(project, "set", "two", "reviewer",
                  read_limit=8 * 1024 * 1024)
        self.wait_package_state(project, "set", "completed")

    def test_recall_affects_only_hit_items_and_revoke_never_completes(self):
        project = "pkg-recall"
        rid_a = "pkg-recall-a"
        rid_b = "pkg-recall-b"
        etag_a = self.up_put(rid_a, 1, 6 * 1024 * 1024)["etag"]
        etag_b = self.up_put(rid_b, 2, 1_000_000)["etag"]
        hit_len = 5 * 1024 * 1024
        self.produce(project, "hit", rid_a, etag_a, 0, hit_len, key="pr-1")
        self.produce(project, "clean", rid_b, etag_b, 0, 400_000, key="pr-2")
        self.create_package(project, "deliver", "pr-req", ["hit", "clean"])
        self.seal(project, "deliver")
        self.claim(project, "deliver", "reviewer")
        # Finish the clean item first.
        ok = self.item(project, "deliver", "clean", "reviewer",
                       read_limit=8 * 1024 * 1024)
        self.assertTrue(ok.complete)
        # Interrupt the large hit item with a real RST, then recall it.
        self.interrupted_read(project, "deliver", "hit", "reviewer",
                              keep=200_000)
        self.wait_delivery(project, "deliver", "reviewer", "hit",
                           completed=False)
        r = httptest.post_json(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/recall-rules",
            {"rid": rid_a, "etag": etag_a, "start": 100_000, "length": 100})
        self.assertEqual(r.status, 201, r.body)
        rule_id = json.loads(r.body)["rule_id"]
        self.wait_delivery(project, "deliver", "reviewer", "clean",
                           completed=True)
        view = self.package(project, "deliver", "reviewer")
        self.assertEqual(view["recall"]["affected_volumes"], ["hit"])
        self.assertEqual(view["recall"]["rule_ids"], [rule_id])
        self.assertEqual(view["completed_items"], ["clean"])
        # The affected item is withheld with the rule id in the header.
        blocked = self.item(project, "deliver", "hit", "reviewer")
        self.assertEqual(blocked.status, 409)
        self.assertEqual(blocked.header("x-recall-rules"), rule_id)
        # The unaffected item still streams (identical bytes).
        again = self.item(project, "deliver", "clean", "reviewer",
                          read_limit=8 * 1024 * 1024)
        self.assertTrue(again.complete)
        self.assertEqual(again.body, render(2, 0, 400_000))
        # Revoke, then finish the previously interrupted item: the pinned
        # version is unchanged and the old partial was never completed.
        self.assertEqual(httptest.delete(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/recall-rules/{rule_id}").status, 200)
        status = self.deliveries(project, "deliver", "reviewer")
        hit = next(i for i in status["items"] if i["volume"] == "hit")
        self.assertFalse(hit["delivery"]["completed"])
        done = self.item(project, "deliver", "hit", "reviewer",
                         read_limit=8 * 1024 * 1024)
        self.assertEqual(done.status, 200)
        self.assertEqual(done.header("x-product-version"), "1")
        self.assertEqual(done.body, render(1, 0, hit_len))
        self.wait_package_state(project, "deliver", "completed")

    def test_state_survives_sigkill_restart(self):
        project = "pkg-restart"
        rid = "pkg-restart-raw"
        other = "pkg-restart-other"
        etag = self.up_put(rid, 1, 6 * 1024 * 1024)["etag"]
        other_etag = self.up_put(other, 2, 1_000_000)["etag"]
        big = 5 * 1024 * 1024
        self.produce(project, "first", rid, etag, 0, big, key="rs-1")
        self.produce(project, "second", other, other_etag, 600_000, 400_000,
                     key="rs-2")
        self.create_package(project, "final", "rs-req", ["first", "second"])
        _s, sealed = self.seal(project, "final")
        self.claim(project, "final", "reviewer")
        self.interrupted_read(project, "final", "first", "reviewer",
                              keep=200_000)
        # Wait for the interrupted read's finalizer to record its partial
        # progress before snapshotting "before" or the restart.
        row = self.wait_delivery(project, "final", "reviewer", "first",
                                 completed=False)
        first_id = row["delivery"]["delivery_id"]
        # Recall only the second item's material, so the pinned first item
        # stays deliverable across the restart.
        rule = httptest.post_json(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/recall-rules",
            {"rid": other, "etag": other_etag, "start": 600_000,
             "length": 10})
        rule_id = json.loads(rule.body)["rule_id"]
        before = self.package(project, "final", "reviewer")

        self.restart()

        after = self.package(project, "final", "reviewer")
        self.assertEqual(after["items"], before["items"])
        self.assertEqual(after["state"], "sealed")
        self.assertEqual(after["recall"]["rule_ids"], [rule_id])
        self.assertEqual(after["completed_items"], [])
        d = self.deliveries(project, "final", "reviewer")
        first = next(i for i in d["items"] if i["volume"] == "first")
        self.assertLess(first["delivery"]["bytes_sent"], big)
        self.assertFalse(first["delivery"]["completed"])
        # The pinned versions still download byte-exactly after the restart,
        # reusing the same durable delivery record.
        done = self.item(project, "final", "first", "reviewer",
                         read_limit=8 * 1024 * 1024)
        self.assertEqual(done.header("x-delivery-id"), first_id)
        self.assertEqual(done.body, render(1, 0, big))
        self.assertEqual(done.header("x-product-version"), "1")
        # The recalled item stays withheld across the restart.
        blocked = self.item(project, "final", "second", "reviewer")
        self.assertEqual(blocked.status, 409)
        self.assertEqual(blocked.header("x-recall-rules"), rule_id)
        self.assertEqual(httptest.delete(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/recall-rules/{rule_id}").status, 200)
        second = self.item(project, "final", "second", "reviewer",
                           read_limit=8 * 1024 * 1024)
        self.assertEqual(second.body, render(2, 600_000, 400_000))
        self.wait_package_state(project, "final", "completed")

    def test_ordinary_volume_and_preview_are_unaffected(self):
        project = "pkg-plain"
        rid = "pkg-plain-raw"
        etag = self.up_put(rid, 1, 500_000)["etag"]
        self.produce(project, "v", rid, etag, 0, 200_000, key="plain-1")
        self.create_package(project, "p", "plain-req", ["v"])
        self.seal(project, "p")
        d = httptest.get("127.0.0.1", self.gw_port,
                         f"/projects/{project}/volumes/v/download")
        self.assertEqual(d.status, 200)
        self.assertEqual(d.body, render(1, 0, 200_000))
        preview = httptest.get("127.0.0.1", self.gw_port, f"/audio/{rid}",
                               {"Range": "bytes=10-109"})
        self.assertEqual(preview.status, 206)
        self.assertEqual(preview.body, render(1, 10, 100))


if __name__ == "__main__":
    unittest.main(verbosity=2)
