#!/usr/bin/env python3
"""Focused integration tests for boundary and concurrency semantics."""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(ROOT, "src"))

import httptest  # noqa: E402
import services  # noqa: E402
from upstream_sim.patterns import VARIANTS, render  # noqa: E402


class GatewayIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runtime = os.path.join(ROOT, "runtime",
                                   f"it-{time.strftime('%Y%m%d-%H%M%S')}")
        os.makedirs(cls.runtime, exist_ok=True)
        cls.up, cls.up_port = services.start_service(
            "upstream_sim",
            ["--state-dir", os.path.join(cls.runtime, "upstream")],
            cls.runtime, os.path.join(cls.runtime, "up.log"))
        cls.gw, cls.gw_port = services.start_service(
            "gateway",
            ["--upstream-port", str(cls.up_port),
             "--db", os.path.join(cls.runtime, "cache.sqlite3"),
             "--blob-dir", os.path.join(cls.runtime, "blobs")],
            cls.runtime, os.path.join(cls.runtime, "gw.log"))
        httptest.wait_ready("127.0.0.1", cls.up_port)
        httptest.wait_ready("127.0.0.1", cls.gw_port)

    @classmethod
    def tearDownClass(cls):
        services.stop_service(cls.gw)
        services.stop_service(cls.up)

    def _post(self, path, payload):
        r = httptest.post_json("127.0.0.1", self.up_port, path, payload)
        self.assertEqual(r.status, 200, r.body)
        return json.loads(r.body)

    def _up_fetches(self):
        r = httptest.get("127.0.0.1", self.up_port, "/control/log")
        log = json.loads(r.body)["log"]
        return [e for e in log if e["event"] == "206"]

    def test_head_does_not_fetch_body(self):
        rid = "rec-head"
        self._post(f"/control/resources/{rid}",
                   {"variant": 1, "length": 2048})
        before = len(self._up_fetches())
        r = httptest.head("127.0.0.1", self.gw_port, f"/audio/{rid}")
        self.assertEqual(r.status, 200)
        self.assertEqual(r.header("content-length"), "2048")
        self.assertTrue(r.header("etag").startswith('"'))
        self.assertEqual(r.body, b"")
        self.assertEqual(len(self._up_fetches()), before,
                         "HEAD must not trigger upstream body reads")
        # A subsequent range GET still works and fetches then.
        r = httptest.get("127.0.0.1", self.gw_port, f"/audio/{rid}",
                         {"Range": "bytes=0-9"})
        self.assertEqual(r.status, 206)
        self.assertEqual(r.body, render(1, 0, 10))
        self.assertGreater(len(self._up_fetches()), before)

    def test_empty_resource(self):
        rid = "rec-empty"
        self._post(f"/control/resources/{rid}",
                   {"variant": 1, "length": 0})
        r = httptest.get("127.0.0.1", self.gw_port, f"/audio/{rid}")
        self.assertEqual(r.status, 200)
        self.assertEqual(r.header("content-length"), "0")
        self.assertTrue(r.complete)
        self.assertEqual(r.body, b"")
        r = httptest.get("127.0.0.1", self.gw_port, f"/audio/{rid}",
                         {"Range": "bytes=0-9"})
        self.assertEqual(r.status, 416)
        self.assertEqual(r.header("content-range"), "bytes */0")

    def test_concurrent_writers_same_gap(self):
        rid = "rec-cc"
        self._post(f"/control/resources/{rid}",
                   {"variant": 2, "length": 1024 * 1024})
        s, e = 400_000, 400_599
        out = []
        errors = []

        def reader():
            try:
                r = httptest.get("127.0.0.1", self.gw_port,
                                 f"/audio/{rid}",
                                 {"Range": f"bytes={s}-{e}"})
                out.append(r.body)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=reader) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertFalse(errors, errors[:1])
        expected = render(2, s, e - s + 1)
        self.assertEqual(len(out), 8)
        self.assertTrue(all(b == expected for b in out))
        # Cache now answers without any upstream call.
        before = len(self._up_fetches())
        r = httptest.get("127.0.0.1", self.gw_port, f"/audio/{rid}",
                         {"Range": f"bytes={s}-{e}"})
        self.assertEqual(r.body, expected)
        self.assertEqual(len(self._up_fetches()), before)

    def test_404_upstream(self):
        r = httptest.get("127.0.0.1", self.gw_port, "/audio/does-not-exist")
        self.assertEqual(r.status, 404)

    def test_unsafe_resource_id_is_400(self):
        for bad in ("..", ".", "a/b"):
            # A slash cannot reach the route as one segment; test the ones
            # the path router actually forwards.
            if "/" in bad:
                continue
            r = httptest.get("127.0.0.1", self.gw_port, f"/audio/{bad}")
            self.assertEqual(r.status, 400, (bad, r.status))


if __name__ == "__main__":
    unittest.main(verbosity=2)
