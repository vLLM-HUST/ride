import unittest
from examples.r12_replica_check import rehearse


class TestReplicaCheck(unittest.TestCase):
    rows = [(i, i, i + 16, 16 if i % 2 else 128) for i in range(200)]

    def test_pause_and_resume(self):
        for pause in (False, True):
            d = rehearse(self.rows, pause)
            self.assertEqual(d["completed"], 200)
            self.assertEqual(sum(d["accepted"]), 200)
            self.assertEqual(d["peak"], 16)
            self.assertEqual(d["resumed_after"], 100 if pause else None)
            self.assertIsNone(d["throughput"])

    def test_skew_uses_guard(self):
        skew = [(0, 0, 16, 4096)] + [(i, i, i+16, 32) for i in range(1, 200)]
        self.assertGreater(rehearse(skew)["guard_choices"], 0)

    def test_no_partial_or_duplicate(self):
        for bad in [self.rows[:-1], self.rows[:1] * 200, [(i, i, i+1, 0) for i in range(200)]]:
            with self.assertRaises(ValueError):
                rehearse(bad)
