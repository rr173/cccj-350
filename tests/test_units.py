#!/usr/bin/env python3
"""Unit tests for the deterministic pieces (no sockets, no subprocess)."""

from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "src"))

from gateway.cache import ByteCache  # noqa: E402
from gateway.ranges import (RangeSyntaxError, clip_intervals,  # noqa: E402
                            if_none_match_hit, if_range_allows,
                            parse_range_header)
from gateway.service import split_gaps  # noqa: E402


class RangeParsingTests(unittest.TestCase):
    def test_closed_open_and_suffix(self):
        self.assertEqual(parse_range_header("bytes=0-99"),
                         [type(parse_range_header("bytes=0-99")[0])(0, 99, None)])
        self.assertEqual(parse_range_header("bytes=100-")[0].end, None)
        self.assertEqual(parse_range_header("bytes=-64")[0].suffix, 64)

    def test_multiple_keep_order(self):
        raw = parse_range_header("bytes=0-9, 0-9, 100-200")
        self.assertEqual(len(raw), 3)
        self.assertEqual(raw[0].start, 0)
        self.assertEqual(raw[2].start, 100)

    def test_syntax_errors_are_distinct(self):
        for bad in ("bytes=", "bytes=abc", "bytes=10-2", "bytes=1-2-3",
                    "bytes=-", "bytes=,,"):
            with self.assertRaises(RangeSyntaxError):
                parse_range_header(bad)

    def test_unknown_unit_is_ignored_not_400(self):
        self.assertEqual(parse_range_header("pets=0-9"), [])

    def test_clip_drops_fully_out_of_bounds(self):
        raw = parse_range_header("bytes=0-9, 900-999, -8")
        res = clip_intervals(raw, 100)
        self.assertEqual(res.intervals, [(0, 9), (92, 99)])
        self.assertEqual(res.unsatisfiable, 1)

    def test_clip_open_tail(self):
        raw = parse_range_header("bytes=50-")
        res = clip_intervals(raw, 100)
        self.assertEqual(res.intervals, [(50, 99)])

    def test_empty_resource_is_416_not_400(self):
        raw = parse_range_header("bytes=0-")
        res = clip_intervals(raw, 0)
        self.assertEqual(res.intervals, [])
        self.assertEqual(res.unsatisfiable, 1)

    def test_conditionals(self):
        self.assertTrue(if_none_match_hit('"a"', "a"))
        self.assertTrue(if_none_match_hit('"a", "b"', "b"))
        self.assertTrue(if_none_match_hit("*", "anything"))
        self.assertFalse(if_none_match_hit('"a"', "b"))
        self.assertTrue(if_range_allows('"a"', "a"))
        self.assertFalse(if_range_allows('"a"', "b"))
        self.assertFalse(if_range_allows("Wed, 21 Oct 2015 07:28:00 GMT", "x"))
        self.assertTrue(if_range_allows(None, "x"))


class GapSplitTests(unittest.TestCase):
    def test_split_respects_one_mib(self):
        plan = split_gaps([(0, 3 * 1024 * 1024 - 1)], 1024 * 1024)
        self.assertEqual(
            plan, [(0, 1048575), (1048576, 2097151),
                   (2097152, 3145727)])
        for s, e in plan:
            self.assertLessEqual(e - s + 1, 1024 * 1024)

    def test_split_multiple_gaps(self):
        plan = split_gaps([(10, 10), (1000, 1000)], 4)
        self.assertEqual(plan, [(10, 10), (1000, 1000)])


class CacheRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="gw-unit-")
        self.cache = ByteCache(
            db_path=os.path.join(self.tmp, "db.sqlite3"),
            blob_dir=os.path.join(self.tmp, "blobs"))

    def tearDown(self):
        self.cache.close()

    def test_roundtrip_and_coverage_proofs(self):
        self.cache.put_meta("r", "e1", 1000, "audio/x-raw")
        h = self.cache.begin_write("e1", 0, 99)
        h.write(b"x" * 100)
        h.commit()
        self.assertEqual(self.cache.coverage("e1"), [(0, 99)])
        self.assertEqual(
            self.cache.missing_ranges("e1", [(0, 200)]), [(100, 200)])
        plan = self.cache.read_plan("e1", 10, 30)
        self.assertEqual(len(plan), 1)
        with open(plan[0][0], "rb") as fh:
            fh.seek(plan[0][1])
            self.assertEqual(fh.read(plan[0][2]), b"x" * 21)

    def test_incomplete_segment_is_refused(self):
        h = self.cache.begin_write("e1", 0, 99)
        h.write(b"x" * 50)
        with self.assertRaises(ValueError):
            h.commit()
        self.assertEqual(self.cache.coverage("e1"), [])
        self.assertEqual(os.listdir(os.path.join(self.tmp, "blobs")), [])

    def test_coverage_is_per_etag(self):
        self.cache.put_meta("r", "e1", 100, "audio/x-raw")
        with self.cache.begin_write("e1", 0, 49) as h:
            h.write(b"a" * 50)
            h.commit()
        # Same offsets, different ETag: no shared proof.
        self.assertEqual(self.cache.missing_ranges("e2", [(0, 49)]),
                         [(0, 49)])
        self.assertEqual(self.cache.missing_ranges("e1", [(0, 49)]), [])

    def test_recovery_drops_parts_and_orphan_rows(self):
        self.cache.put_meta("r", "e1", 1000, "audio/x-raw")
        with self.cache.begin_write("e1", 0, 99) as h:
            h.write(b"x" * 100)
            h.commit()
        # Simulate a crash after a .part file exists but before commit.
        h2 = self.cache.begin_write("e1", 200, 299)
        h2.write(b"y" * 40)
        part_path = h2._part_path
        self.assertTrue(os.path.isfile(part_path))
        # And an orphan row pointing at a deleted file.
        self.cache._register_segment("e1", 500, 599,
                                     os.path.join(self.tmp, "blobs", "ghost"))
        self.cache.close()

        reopened = ByteCache(
            db_path=os.path.join(self.tmp, "db.sqlite3"),
            blob_dir=os.path.join(self.tmp, "blobs"))
        try:
            names = os.listdir(os.path.join(self.tmp, "blobs"))
            self.assertFalse(any(n.endswith(".part") for n in names))
            self.assertEqual(reopened.coverage("e1"), [(0, 99)])
            with self.assertRaises(KeyError):
                reopened.read_plan("e1", 500, 550)
            # The surviving segment still serves.
            plan = reopened.read_plan("e1", 0, 99)
            self.assertTrue(plan)
        finally:
            reopened.close()

    def test_read_plan_stitches_overlapping_segments(self):
        self.cache.put_meta("r", "e1", 1000, "audio/x-raw")
        with self.cache.begin_write("e1", 0, 99) as h:
            h.write(bytes(range(100)))
            h.commit()
        with self.cache.begin_write("e1", 50, 199) as h:
            h.write(bytes(range(50, 200)))
            h.commit()
        # A read spanning both segments must stitch contiguous sources.
        plan = self.cache.read_plan("e1", 40, 150)
        assembled = b""
        for path, offset, count in plan:
            with open(path, "rb") as fh:
                fh.seek(offset)
                assembled += fh.read(count)
        self.assertEqual(assembled, bytes(range(40, 151)))
        # Missing tail still raises rather than inventing data.
        with self.assertRaises(KeyError):
            self.cache.read_plan("e1", 40, 250)

    def test_orphan_blob_without_row_is_reaped(self):
        self.cache.put_meta("r", "e1", 1000, "audio/x-raw")
        with self.cache.begin_write("e1", 0, 99) as h:
            h.write(b"x" * 100)
            h.commit()
        # Simulate a crash between rename and the metadata row commit.
        orphan = os.path.join(self.tmp, "blobs", "e1.200-299.bin")
        with open(orphan, "wb") as fh:
            fh.write(b"y" * 100)
        self.cache.close()
        reopened = ByteCache(
            db_path=os.path.join(self.tmp, "db.sqlite3"),
            blob_dir=os.path.join(self.tmp, "blobs"))
        try:
            names = os.listdir(os.path.join(self.tmp, "blobs"))
            self.assertNotIn("e1.200-299.bin", names)
            self.assertEqual(reopened.coverage("e1"), [(0, 99)])
        finally:
            reopened.close()

    def test_stale_etag_segments_are_reaped_on_restart(self):
        self.cache.put_meta("r", "e-new", 100, "audio/x-raw")
        with self.cache.begin_write("e-old", 0, 9) as h:
            h.write(b"z" * 10)
            h.commit()
        self.cache.close()
        reopened = ByteCache(
            db_path=os.path.join(self.tmp, "db.sqlite3"),
            blob_dir=os.path.join(self.tmp, "blobs"))
        try:
            self.assertEqual(reopened.coverage("e-old"), [])
            self.assertEqual(
                reopened._conn.execute(
                    "SELECT COUNT(*) FROM segments").fetchone()[0], 0)
        finally:
            reopened.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
