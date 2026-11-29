#!/usr/bin/env python3
"""Tests for project-level delivery recall rules.

Two layers mirror the existing test layout:

* in-process unit tests use the deterministic FakeUpstream and exercise rule
  registration, overlap semantics, job cancellation and quota release;
* HTTP integration tests start the real simulator + gateway and prove what a
  client can actually download across registration, clean replacement,
  revocation, in-flight interruption and a SIGKILL restart.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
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
from gateway.upstream import ResourceMeta, UpstreamNotFound  # noqa: E402
from gateway.volumes import RecallRule, VolumeStore  # noqa: E402
from upstream_sim.patterns import render  # noqa: E402


class FakeUpstream:
    def __init__(self):
        self.resources: dict[str, tuple[str, int, int]] = {}

    def add(self, rid, etag, length, variant):
        self.resources[rid] = (etag, length, variant)

    def swap(self, rid, etag):
        _old, length, variant = self.resources[rid]
        self.resources[rid] = (etag, length, variant)

    def remove(self, rid):
        self.resources.pop(rid, None)

    def head(self, rid):
        if rid not in self.resources:
            raise UpstreamNotFound(rid)
        etag, length, _ = self.resources[rid]
        return ResourceMeta(rid, etag, length, "audio/x-raw")

    def fetch(self, rid, etag, start, end, sink):
        cur_etag, length, variant = self.resources[rid]
        if etag != cur_etag:
            from gateway.upstream import PreconditionFailed
            raise PreconditionFailed(cur_etag)
        if end >= length:
            raise AssertionError("fake read beyond the resource")
        data = render(variant, start, end - start + 1)
        sink.write(data)
        return len(data)


class RecallStoreCase(unittest.TestCase):
    PROJECT = "proj"

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="gw-recall-")
        self.up = FakeUpstream()
        self.up.add("a", "a-1", 8 * 1024 * 1024, 1)
        self.up.add("b", "b-1", 4 * 1024 * 1024, 2)
        self.store = VolumeStore(
            os.path.join(self.tmp, "v.sqlite3"),
            os.path.join(self.tmp, "data"), self.up,
            default_quota=64 * 1024 * 1024, workers=2)

    def tearDown(self):
        try:
            self.store.close()
        finally:
            shutil.rmtree(self.tmp, ignore_errors=True)

    def reopen(self):
        """Simulate a restart on the same durable state (fresh upstream)."""
        self.store.close()
        up2 = FakeUpstream()
        up2.resources = dict(self.up.resources)
        self.store = VolumeStore(
            os.path.join(self.tmp, "v.sqlite3"),
            os.path.join(self.tmp, "data"), up2,
            default_quota=64 * 1024 * 1024, workers=2)
        self.up = up2

    def submit(self, vol="v", key="k1", items=None, base=None,
               project=None):
        if items is None:
            items = [{"rid": "a", "etag": "a-1", "start": 0,
                      "length": 1000}]
        return self.store.submit(project or self.PROJECT, vol, base, key,
                                 items)

    def wait_finished(self, job, timeout=20.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            current = self.store.get_job(job.project, job.id)
            if not current.active:
                return current
            time.sleep(0.01)
        self.fail(f"job {job.id} never finished")

    def download_lease(self, vol="v", project=None):
        return self.store.open_download(project or self.PROJECT, vol)

    def rule(self, rid="a", etag="a-1", start=100, length=100,
             project=None):
        return self.store.register_recall(
            project or self.PROJECT,
            {"rid": rid, "etag": etag, "start": start, "length": length})


class RegistrationTests(RecallStoreCase):
    def test_rule_has_independent_id_and_is_listed(self):
        r1 = self.rule(start=0, length=10)
        r2 = self.rule(start=20, length=10)
        self.assertTrue(r1.id.startswith("rr-"))
        self.assertNotEqual(r1.id, r2.id)
        rules = self.store.list_recall_rules(self.PROJECT)
        self.assertEqual([r.id for r in rules], [r1.id, r2.id])
        self.assertTrue(all(r.active for r in rules))
        active = self.store.list_recall_rules(self.PROJECT,
                                              include_revoked=False)
        self.assertEqual(len(active), 2)

    def test_validation_requires_strong_etag_and_positive_length(self):
        for bad in [
            {"rid": "a", "etag": 'W/"weak"', "start": 0, "length": 1},
            {"rid": "a", "etag": "a-1", "start": 0, "length": 0},
            {"rid": "a", "etag": "a-1", "start": -1, "length": 1},
            {"rid": "bad/rid", "etag": "a-1", "start": 0, "length": 1},
            {"rid": "a", "etag": "a-1", "start": 0},
        ]:
            with self.assertRaises(GatewayError) as ctx:
                self.store.register_recall(self.PROJECT, bad)
            self.assertEqual(ctx.exception.status, 400, bad)

    def test_rules_are_project_scoped(self):
        self.rule(project=self.PROJECT)
        self.assertEqual(self.store.list_recall_rules("other"), [])

    def test_revoke_lifts_one_rule_and_keeps_audit_row(self):
        r1 = self.rule(start=0, length=10)
        r2 = self.rule(start=0, length=10)
        revoked = self.store.revoke_recall(self.PROJECT, r1.id)
        self.assertFalse(revoked.active)
        self.assertEqual(len(self.store.list_recall_rules(
            self.PROJECT, include_revoked=False)), 1)
        all_rules = self.store.list_recall_rules(self.PROJECT)
        self.assertEqual(len(all_rules), 2)
        with self.assertRaises(GatewayError) as ctx:
            self.store.revoke_recall(self.PROJECT, r1.id)
        self.assertEqual(ctx.exception.status, 404)
        with self.assertRaises(GatewayError) as ctx:
            self.store.revoke_recall(self.PROJECT, "rr-does-not-exist")
        self.assertEqual(ctx.exception.status, 404)
        # The second, independent rule on the same bytes still applies.
        from gateway.volumes import Item
        self.assertEqual(
            self.store.transfer_hits_recall(
                self.PROJECT, (Item("a", "a-1", 0, 5),)),
            (r2.id,))


class OverlapSemanticsTests(RecallStoreCase):
    def _item(self, start, length, rid="a", etag="a-1"):
        from gateway.volumes import Item
        return Item(rid, etag, start, length)

    def test_match_requires_project_material_etag_and_real_byte(self):
        rule = RecallRule("rr-1", "p", "a", "a-1", 100, 50, 0.0, None)
        # Same project/material/ETag, genuine overlaps.
        self.assertTrue(rule.matches_item("p", self._item(149, 1)))
        self.assertTrue(rule.matches_item("p", self._item(0, 101)))
        self.assertTrue(rule.matches_item("p", self._item(110, 10)))
        # End-to-end adjacency shares no byte and must not hit.
        self.assertFalse(rule.matches_item("p", self._item(50, 50)))  # ends 100
        self.assertFalse(rule.matches_item("p", self._item(150, 50)))  # starts 150
        # Different project / material / ETag never hits.
        self.assertFalse(rule.matches_item("other", self._item(110, 10)))
        self.assertFalse(rule.matches_item(
            "p", self._item(110, 10, rid="b", etag="b-1")))
        self.assertFalse(rule.matches_item(
            "p", self._item(110, 10, etag="a-2")))

    def test_rules_work_after_upstream_swap_or_offline(self):
        self.rule(etag="a-1", start=0, length=100)
        self.up.swap("a", "a-2")  # upstream changed version
        # Rules are managed against recorded ETags without upstream access.
        rules = self.store.list_recall_rules(self.PROJECT)
        self.assertEqual(len(rules), 1)
        self.up.remove("a")  # upstream offline
        rules = self.store.list_recall_rules(self.PROJECT)
        self.assertEqual(rules[0].etag, "a-1")
        self.store.revoke_recall(self.PROJECT, rules[0].id)


class PublishedVolumeTests(RecallStoreCase):
    def _publish(self, key="k1", items=None, vol="v", base=None):
        job, created = self.submit(vol=vol, key=key, items=items, base=base)
        self.assertTrue(created)
        done = self.wait_finished(job)
        self.assertEqual(done.status, "done")
        return done

    def test_published_volume_is_blocked_and_names_rule(self):
        items = [{"rid": "a", "etag": "a-1", "start": 0, "length": 1000}]
        self._publish(items=items)
        rule = self.rule(start=500, length=10)
        with self.assertRaises(GatewayError) as ctx:
            self.download_lease()
        self.assertEqual(ctx.exception.status, 409)
        self.assertIn(rule.id, ctx.exception.message)
        self.assertEqual(ctx.exception.extra_headers["X-Recall-Rules"],
                         rule.id)
        info = self.store.volume_info(self.PROJECT, "v")
        self.assertEqual(info.recall_rule_ids, (rule.id,))
        self.assertTrue(info.as_dict()["delivery_blocked"])

    def test_non_overlapping_rule_does_not_block(self):
        self._publish(items=[{"rid": "a", "etag": "a-1",
                              "start": 0, "length": 1000}])
        # Adjacent after the product: no shared byte.
        self.rule(start=1000, length=100)
        lease = self.download_lease()
        self.assertEqual(lease.fh.read(), render(1, 0, 1000))
        lease.release()
        info = self.store.volume_info(self.PROJECT, "v")
        self.assertEqual(info.recall_rule_ids, ())

    def test_adjacent_ranges_are_accepted_but_overlapping_rejected(self):
        # Rule covers [100, 200). An item ending exactly at 100 or starting
        # exactly at 200 shares no byte and must be accepted.
        self.rule(start=100, length=100)
        job, created = self.submit(
            key="adj-before",
            items=[{"rid": "a", "etag": "a-1", "start": 0, "length": 100}])
        self.assertTrue(created)
        self.assertEqual(self.wait_finished(job).status, "done")
        job2, created2 = self.submit(
            vol="w", key="adj-after",
            items=[{"rid": "a", "etag": "a-1", "start": 200, "length": 50}])
        self.assertTrue(created2)
        self.assertEqual(self.wait_finished(job2).status, "done")
        with self.assertRaises(GatewayError) as ctx:
            self.submit(vol="x", key="overlap",
                        items=[{"rid": "a", "etag": "a-1",
                                "start": 199, "length": 2}])
        self.assertEqual(ctx.exception.status, 409)

    def test_revoke_restores_download_only_when_no_other_rule_hits(self):
        items = [{"rid": "a", "etag": "a-1", "start": 0, "length": 1000}]
        self._publish(items=items)
        r1 = self.rule(start=10, length=10)
        r2 = self.rule(start=20, length=10)
        with self.assertRaises(GatewayError):
            self.download_lease()
        self.store.revoke_recall(self.PROJECT, r1.id)
        # The independent second rule still withholds the whole volume.
        with self.assertRaises(GatewayError) as ctx:
            self.download_lease()
        self.assertIn(r2.id, ctx.exception.message)
        self.store.revoke_recall(self.PROJECT, r2.id)
        lease = self.download_lease()
        self.assertEqual(len(lease.fh.read()), 1000)
        lease.release()
        info = self.store.volume_info(self.PROJECT, "v")
        self.assertFalse(info.as_dict()["delivery_blocked"])

    def test_clean_replacement_publishes_and_is_downloadable_while_old_blocked(
            self):
        self._publish(key="k1", items=[{"rid": "a", "etag": "a-1",
                                        "start": 0, "length": 1000}])
        self.rule(start=0, length=100)
        with self.assertRaises(GatewayError):
            self.download_lease()
        # A clean replacement using different bytes (no overlap) is accepted.
        done2 = self._publish(
            key="k2", base=1,
            items=[{"rid": "a", "etag": "a-1", "start": 5000,
                    "length": 500}])
        self.assertEqual(done2.result_version, 2)
        lease = self.download_lease()
        self.assertEqual(lease.product.version, 2)
        self.assertEqual(lease.fh.read(), render(1, 5000, 500))
        lease.release()
        # Retention now charges only the published replacement.
        self.assertEqual(
            self.store.project_info(self.PROJECT)["occupied_bytes"], 500)

    def test_old_version_still_constrained_after_clean_swap(self):
        self._publish(key="k1", items=[{"rid": "a", "etag": "a-1",
                                        "start": 0, "length": 1000}])
        self._publish(key="k2", base=1,
                      items=[{"rid": "a", "etag": "a-1", "start": 5000,
                              "length": 500}])
        # Rule hits v1's bytes only; current version v2 stays clean.
        self.rule(start=0, length=100)
        lease = self.download_lease()
        self.assertEqual(lease.product.version, 2)
        lease.release()

    def test_preview_audio_path_is_unaffected_covered_at_http_layer(self):
        # The recall machinery only touches volume downloads/production; the
        # /audio preview service has no dependency on the recall index.
        self.rule(start=0, length=100)
        self.assertEqual(len(self.store._recall_index), 1)


class ProductionRecallTests(RecallStoreCase):
    def test_manifest_hitting_rule_is_rejected_before_acceptance(self):
        self.rule(start=100, length=100)
        with self.assertRaises(GatewayError) as ctx:
            self.submit(key="new", items=[
                {"rid": "a", "etag": "a-1", "start": 150, "length": 10}])
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(
            self.store.project_info(self.PROJECT)["occupied_bytes"], 0)
        # A clean request in the same project is accepted normally.
        job, created = self.submit(
            key="clean", items=[{"rid": "a", "etag": "a-1",
                                 "start": 1000, "length": 10}])
        self.assertTrue(created)
        self.assertEqual(self.wait_finished(job).status, "done")

    def test_registration_cancels_running_job_and_releases_reservation(self):
        self.store.set_quota(self.PROJECT, 5000)
        self.store.production_pause.arm(0)
        job, _ = self.submit(items=[{"rid": "a", "etag": "a-1",
                                     "start": 0, "length": 4000}])
        deadline = time.time() + 10
        while time.time() < deadline and \
                not self.store.production_pause.entered:
            time.sleep(0.01)
        self.assertTrue(self.store.production_pause.entered)
        self.assertEqual(
            self.store.project_info(self.PROJECT)["occupied_bytes"], 4000)
        rule = self.rule(start=10, length=10)
        self.store.production_pause.disarm()
        final = self.wait_finished(job)
        self.assertEqual(final.status, "recalled")
        self.assertIn(rule.id, final.error or "")
        self.assertEqual(
            self.store.project_info(self.PROJECT)["occupied_bytes"], 0)
        staging = os.path.join(self.tmp, "data", "staging")
        self.assertFalse(os.listdir(staging))

    def test_registration_recalls_fully_produced_unpublished_job(self):
        # Hold the worker between "all bytes durable" and publication.
        self.store.publish_pause.arm()
        job, _ = self.submit(items=[{"rid": "a", "etag": "a-1",
                                     "start": 0, "length": 2000}])
        deadline = time.time() + 10
        while time.time() < deadline and not self.store.publish_pause.entered:
            time.sleep(0.01)
        self.assertTrue(self.store.publish_pause.entered)
        self.rule(start=0, length=10)
        self.store.publish_pause.disarm()
        final = self.wait_finished(job)
        self.assertEqual(final.status, "recalled")
        self.assertIsNone(final.result_version)
        # Nothing was ever published.
        with self.assertRaises(GatewayError) as ctx:
            self.download_lease()
        self.assertEqual(ctx.exception.status, 404)

    def test_replay_returns_original_cancelled_job_after_revoke(self):
        items = [{"rid": "a", "etag": "a-1", "start": 0, "length": 100}]
        self.store.production_pause.arm(0)
        job, _ = self.submit(key="rk", items=items)
        deadline = time.time() + 10
        while time.time() < deadline and \
                not self.store.production_pause.entered:
            time.sleep(0.01)
        rule = self.rule(start=0, length=10)
        self.store.production_pause.disarm()
        self.assertEqual(self.wait_finished(job).status, "recalled")
        self.store.revoke_recall(self.PROJECT, rule.id)
        # Same request key still returns the original, now-terminal job; the
        # revocation never restarts it.
        again, created = self.submit(key="rk", items=items)
        self.assertFalse(created)
        self.assertEqual(again.id, job.id)
        self.assertEqual(again.status, "recalled")

    def test_publish_before_recall_treats_product_as_published(self):
        done = self.wait_finished(
            self.submit(items=[{"rid": "a", "etag": "a-1",
                                "start": 0, "length": 100}])[0])
        self.assertEqual(done.status, "done")
        self.rule(start=0, length=10)
        info = self.store.volume_info(self.PROJECT, "v")
        self.assertTrue(info.as_dict()["delivery_blocked"])
        with self.assertRaises(GatewayError):
            self.download_lease()


class PersistenceTests(RecallStoreCase):
    def test_rules_survive_restart_and_constrain_old_volumes(self):
        items = [{"rid": "a", "etag": "a-1", "start": 0, "length": 2000}]
        self.wait_finished(self.submit(items=items)[0])
        rule = self.rule(start=100, length=100)
        self.reopen()
        rules = self.store.list_recall_rules(self.PROJECT)
        self.assertEqual([r.id for r in rules], [rule.id])
        # The volume was built before the restart; its backfilled manifest
        # still makes the rule apply.
        with self.assertRaises(GatewayError) as ctx:
            self.download_lease()
        self.assertEqual(ctx.exception.status, 409)
        self.assertIn(rule.id, ctx.exception.message)
        self.store.revoke_recall(self.PROJECT, rule.id)
        lease = self.download_lease()
        self.assertEqual(len(lease.fh.read()), 2000)
        lease.release()

    def test_active_job_hitting_rule_after_restart_is_recalled(self):
        self.store.production_pause.arm(3000)
        job, _ = self.submit(items=[{"rid": "a", "etag": "a-1",
                                     "start": 0, "length": 20000}])
        deadline = time.time() + 10
        while time.time() < deadline and \
                not self.store.production_pause.entered:
            time.sleep(0.01)
        self.rule(start=0, length=50)
        self.store.production_pause.disarm()
        self.reopen()
        final = self.wait_finished(self.store.get_job(self.PROJECT, job.id))
        self.assertEqual(final.status, "recalled")
        self.assertEqual(
            self.store.project_info(self.PROJECT)["occupied_bytes"], 0)

    def test_legacy_product_without_job_id_is_backfilled_and_constrained(self):
        import sqlite3
        items = [{"rid": "a", "etag": "a-1", "start": 0, "length": 2000}]
        self.wait_finished(self.submit(items=items)[0])
        # Simulate a database written by a pre-recall build: drop the
        # job_id column linkage by nulling it, as if the migration never ran.
        self.store.close()
        db = os.path.join(self.tmp, "v.sqlite3")
        con = sqlite3.connect(db)
        con.execute("UPDATE products SET job_id=NULL")
        con.commit()
        con.close()
        # Reopening triggers the migration; the rule must still resolve the
        # product's manifest through the backfilled job_id.
        self.reopen()
        rule = self.rule(start=100, length=100)
        with self.assertRaises(GatewayError) as ctx:
            self.download_lease()
        self.assertEqual(ctx.exception.status, 409)
        self.assertIn(rule.id, ctx.exception.message)


class GatewayRecallIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runtime = tempfile.mkdtemp(prefix="gw-recall-it-")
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

    def _restart_gateway(self, log="gw-restart.log"):
        services.kill_hard(type(self).gw)
        type(self).gw, type(self).gw_port = services.start_service(
            "gateway",
            ["--upstream-port", str(self.up_port),
             "--db", os.path.join(self.runtime, "cache.sqlite3"),
             "--blob-dir", os.path.join(self.runtime, "blobs"),
             "--volume-db", os.path.join(self.runtime, "volumes.sqlite3"),
             "--volume-dir", os.path.join(self.runtime, "volumes"),
             "--project-quota", str(64 * 1024 * 1024)],
            self.runtime, os.path.join(self.runtime, log))
        httptest.wait_ready("127.0.0.1", self.gw_port)

    def setUp(self):
        # The pause hooks are process-global test controls: clear any state a
        # previous test (or a gateway process it killed) left behind so tests
        # never block each other's background workers.
        self._clear_pauses()
        self.addCleanup(self._clear_pauses)

    def _clear_pauses(self):
        try:
            httptest.delete("127.0.0.1", self.gw_port,
                           "/control/production-pause")
            httptest.delete("127.0.0.1", self.gw_port,
                           "/control/publish-pause")
        except ConnectionError:
            pass

    def up_put(self, rid, variant, length):
        r = httptest.post_json("127.0.0.1", self.up_port,
                               f"/control/resources/{rid}",
                               {"variant": variant, "length": length})
        self.assertEqual(r.status, 200, r.body)
        return json.loads(r.body)

    def submit(self, project, volume, payload):
        r = httptest.post_json(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/volumes/{volume}/productions", payload)
        return r.status, json.loads(r.body)

    def wait_job(self, project, job_id, timeout=30.0):
        deadline = time.time() + timeout
        body = {}
        while time.time() < deadline:
            r = httptest.get("127.0.0.1", self.gw_port,
                             f"/projects/{project}/jobs/{job_id}")
            self.assertEqual(r.status, 200, r.body)
            body = json.loads(r.body)
            if body["state"] not in ("queued", "running"):
                return body
            time.sleep(0.01)
        self.fail(f"job {job_id} did not finish: {body}")

    def download(self, project, volume, **kw):
        return httptest.get(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/volumes/{volume}/download", **kw)

    def register(self, project, payload):
        r = httptest.post_json(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/recall-rules", payload)
        return r.status, json.loads(r.body)

    def rules(self, project, include_revoked="true"):
        r = httptest.get(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/recall-rules?include_revoked="
            f"{include_revoked}")
        self.assertEqual(r.status, 200, r.body)
        return json.loads(r.body)["rules"]

    def revoke(self, project, rule_id):
        return httptest.delete(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/recall-rules/{rule_id}")

    def test_full_lifecycle_register_replace_revoke(self):
        project = "proj-life"
        rid = "rec-life"
        meta = self.up_put(rid, 1, 2 * 1024 * 1024)
        etag = meta["etag"]
        status, job = self.submit(project, "vol", {
            "base_version": None, "request_key": "life-1",
            "items": [{"rid": rid, "etag": etag, "start": 0,
                       "length": 300_000}]})
        self.assertEqual(status, 202)
        self.assertEqual(self.wait_job(project, job["job_id"])["state"],
                         "done")
        d = self.download(project, "vol")
        self.assertEqual(d.status, 200)
        self.assertEqual(d.body, render(1, 0, 300_000))

        # Register a rule hitting a middle slice of the product.
        status, rule = self.register(project, {
            "rid": rid, "etag": etag, "start": 100_000, "length": 50_000})
        self.assertEqual(status, 201, rule)
        rule_id = rule["rule_id"]
        blocked = self.download(project, "vol")
        self.assertEqual(blocked.status, 409)
        self.assertEqual(blocked.header("x-recall-rules"), rule_id)
        info = json.loads(httptest.get(
            "127.0.0.1", self.gw_port,
            f"/projects/{project}/volumes").body)
        vol_info = next(v for v in info["volumes"] if v["volume"] == "vol")
        self.assertEqual(vol_info["recall_rule_ids"], [rule_id])
        # The retained bytes are still charged (the version is preserved).
        self.assertEqual(info["occupied_bytes"], 300_000)

        # A clean replacement (non-overlapping range) publishes normally.
        status, job2 = self.submit(project, "vol", {
            "base_version": 1, "request_key": "life-2",
            "items": [{"rid": rid, "etag": etag, "start": 800_000,
                       "length": 120_000}]})
        self.assertEqual(status, 202, job2)
        self.assertEqual(self.wait_job(project, job2["job_id"])["state"],
                         "done")
        d2 = self.download(project, "vol")
        self.assertEqual(d2.status, 200)
        self.assertEqual(d2.header("x-product-version"), "2")
        self.assertEqual(d2.body, render(1, 800_000, 120_000))

        # A new request whose manifest contains the withheld range is refused.
        bad_status, bad = self.submit(project, "other", {
            "base_version": None, "request_key": "life-bad",
            "items": [{"rid": rid, "etag": etag, "start": 120_000,
                       "length": 1000}]})
        self.assertEqual(bad_status, 409, bad)
        self.assertIn(rule_id, bad["error"])

        # Revoking restores any still-blocked current version; here the clean
        # version stays downloadable and the rule moves to revoked state.
        r = self.revoke(project, rule_id)
        self.assertEqual(r.status, 200, r.body)
        self.assertFalse(json.loads(r.body)["active"])
        self.assertEqual(len(self.rules(project, "false")), 0)
        self.assertEqual(len(self.rules(project)), 1)
        d3 = self.download(project, "vol")
        self.assertTrue(d3.complete and d3.body == render(1, 800_000, 120_000))

        # Internal preview traffic is unaffected by the rule (now revoked, and
        # the /audio surface never consulted recall anyway).
        preview = httptest.get("127.0.0.1", self.gw_port, f"/audio/{rid}",
                               {"Range": "bytes=0-99"})
        self.assertEqual(preview.status, 206)
        self.assertEqual(preview.body, render(1, 0, 100))

    def test_two_independent_rules_each_need_revocation(self):
        project = "proj-two"
        rid = "rec-two"
        etag = self.up_put(rid, 1, 1_000_000)["etag"]
        status, job = self.submit(project, "v", {
            "base_version": None, "request_key": "two-1",
            "items": [{"rid": rid, "etag": etag, "start": 0,
                       "length": 400_000}]})
        self.assertEqual(status, 202)
        self.wait_job(project, job["job_id"])
        _s, r1 = self.register(project, {"rid": rid, "etag": etag,
                                         "start": 0, "length": 10})
        _s, r2 = self.register(project, {"rid": rid, "etag": etag,
                                         "start": 20, "length": 10})
        blocked = self.download(project, "v")
        self.assertEqual(blocked.status, 409)
        header = blocked.header("x-recall-rules").split()
        self.assertEqual(set(header), {r1["rule_id"], r2["rule_id"]})
        self.revoke(project, r1["rule_id"])
        blocked2 = self.download(project, "v")
        self.assertEqual(blocked2.status, 409)
        self.assertEqual(blocked2.header("x-recall-rules"), r2["rule_id"])
        self.revoke(project, r2["rule_id"])
        ok = self.download(project, "v")
        self.assertEqual(ok.status, 200)

    def test_inflight_download_is_interrupted_and_not_revived(self):
        project = "proj-inflight"
        rid = "rec-inflight"
        length = 6 * 1024 * 1024
        etag = self.up_put(rid, 1, length)["etag"]
        status, job = self.submit(project, "big", {
            "base_version": None, "request_key": "inf-1",
            "items": [{"rid": rid, "etag": etag, "start": 0,
                       "length": length}]})
        self.assertEqual(status, 202)
        self.wait_job(project, job["job_id"])

        sock = socket.create_connection(("127.0.0.1", self.gw_port),
                                        timeout=20)
        try:
            sock.sendall(
                b"GET /projects/proj-inflight/volumes/big/download "
                b"HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            received = b""
            while b"\r\n\r\n" not in received:
                received += sock.recv(4096)
            head, _, body = received.partition(b"\r\n\r\n")
            self.assertIn(b"200 OK", head)
            # Read a modest prefix, then register the rule while the transfer
            # is in flight.
            while len(body) < 200_000:
                chunk = sock.recv(65536)
                self.assertTrue(chunk, "socket closed before the prefix")
                body += chunk
            _s, rule = self.register(project, {
                "rid": rid, "etag": etag, "start": 0, "length": 100})
            # Drain: the response must end well before Content-Length.
            declared = None
            for line in head.split(b"\r\n"):
                if line.lower().startswith(b"content-length:"):
                    declared = int(line.split(b":")[1])
            while True:
                try:
                    chunk = sock.recv(1 << 20)
                except (ConnectionError, OSError):
                    break
                if not chunk:
                    break
                body += chunk
            self.assertLess(len(body), declared,
                            f"got {len(body)} of {declared} bytes")
            # Revoking must not resume the interrupted response.
            self.revoke(project, rule["rule_id"])
            leftover = sock.recv(65536)
            self.assertEqual(leftover, b"")
        finally:
            sock.close()
        # A fresh download after revocation completes fully.
        fresh = self.download(project, "big")
        self.assertEqual(fresh.status, 200)
        self.assertTrue(fresh.complete)
        self.assertEqual(len(fresh.body), length)

    def test_slow_client_cannot_block_rule_effect(self):
        project = "proj-slow"
        rid = "rec-slow"
        length = 4 * 1024 * 1024
        etag = self.up_put(rid, 1, length)["etag"]
        status, job = self.submit(project, "slow", {
            "base_version": None, "request_key": "slow-1",
            "items": [{"rid": rid, "etag": etag, "start": 0,
                       "length": length}]})
        self.assertEqual(status, 202)
        self.wait_job(project, job["job_id"])
        # A download that only consumes headers/first bytes holds a lease.
        sock = socket.create_connection(("127.0.0.1", self.gw_port),
                                        timeout=20)
        try:
            sock.sendall(
                b"GET /projects/proj-slow/volumes/slow/download "
                b"HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
            buf = b""
            while b"\r\n\r\n" not in buf:
                buf += sock.recv(4096)
            # Registration returns promptly despite the stalled reader.
            started = time.time()
            _status, rule = self.register(project, {
                "rid": rid, "etag": etag, "start": 0, "length": 10})
            self.assertLess(time.time() - started, 5.0)
            # New downloads are refused immediately.
            self.assertEqual(self.download(project, "slow").status, 409)
            self.revoke(project, rule["rule_id"])
        finally:
            sock.close()

    def test_rules_persist_across_sigkill_restart(self):
        # A clean published volume in one project proves rule persistence and
        # the products.job_id backfill; a paused unfinished job in another
        # project proves recovery drives accepted jobs into the recall state.
        clean_project = "proj-restart-clean"
        job_project = "proj-restart-job"
        rid = "rec-restart"
        etag = self.up_put(rid, 1, 1_000_000)["etag"]

        status, job = self.submit(clean_project, "v", {
            "base_version": None, "request_key": "rs-1",
            "items": [{"rid": rid, "etag": etag, "start": 700_000,
                       "length": 200_000}]})
        self.assertEqual(status, 202)
        self.wait_job(clean_project, job["job_id"])

        httptest.post_json("127.0.0.1", self.gw_port,
                           "/control/production-pause", {"after_bytes": 1})
        status, job2 = self.submit(job_project, "v2", {
            "base_version": None, "request_key": "rs-2",
            "items": [{"rid": rid, "etag": etag, "start": 0,
                       "length": 500_000}]})
        self.assertEqual(status, 202, job2)
        deadline = time.time() + 15
        while time.time() < deadline:
            r = httptest.get("127.0.0.1", self.gw_port,
                             "/control/production-pause")
            if json.loads(r.body)["reached"]:
                break
            time.sleep(0.02)
        self.assertTrue(json.loads(r.body)["reached"])

        # Register two project-scoped rules: one hits the paused job's head,
        # one hits the clean volume's region in the other project.
        _s, job_rule = self.register(job_project, {
            "rid": rid, "etag": etag, "start": 50, "length": 50})
        _s, vol_rule = self.register(clean_project, {
            "rid": rid, "etag": etag, "start": 700_100, "length": 10})
        # A new request whose manifest hits a rule is refused at once.
        self.assertEqual(self.submit(job_project, "v3", {
            "base_version": None, "request_key": "rs-bad",
            "items": [{"rid": rid, "etag": etag, "start": 0,
                       "length": 100}]})[0], 409)

        # SIGKILL restart: durable rules survive and recovery re-evaluates
        # both the already-accepted job and the pre-upgrade-built volume.
        self._restart_gateway(log="gw-restart.log")
        self.assertEqual(
            [r["rule_id"] for r in self.rules(job_project)],
            [job_rule["rule_id"]])
        final = self.wait_job(job_project, job2["job_id"])
        self.assertEqual(final["state"], "recalled", final)
        self.assertEqual(
            json.loads(httptest.get(
                "127.0.0.1", self.gw_port,
                f"/projects/{job_project}/volumes").body)["occupied_bytes"],
            0)

        # The volume made before the restart is blocked by its persisted rule
        # through the products.job_id backfill, and names the rule id.
        blocked = self.download(clean_project, "v")
        self.assertEqual(blocked.status, 409)
        self.assertEqual(blocked.header("x-recall-rules"),
                         vol_rule["rule_id"])
        # Revoking that rule restores the still-current clean volume.
        self.revoke(clean_project, vol_rule["rule_id"])
        ok = self.download(clean_project, "v")
        self.assertEqual(ok.status, 200)
        self.assertTrue(ok.complete)
        self.assertEqual(ok.body, render(1, 700_000, 200_000))
        # Revoking the job rule does not resurrect the recalled job.
        self.revoke(job_project, job_rule["rule_id"])
        self.assertEqual(
            self.wait_job(job_project, job2["job_id"])["state"],
            "recalled")


if __name__ == "__main__":
    unittest.main(verbosity=2)
