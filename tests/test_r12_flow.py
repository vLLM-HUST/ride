import unittest

from examples.r12_flow import summarize


class TestFlow(unittest.TestCase):
    def setUp(self):
        self.trace = dict(output=9, rows=[dict(start=1, end=2, tokens=4),
                                         dict(start=3, end=5, tokens=5)])
        self.rows = [dict(prefix=3, reencoded=3, native=4, before=2, frames=2, chars=9, total_chars=9),
                     dict(prefix=0, reencoded=6, native=5, before=0, frames=4, chars=0, total_chars=16)]

    def test_exclude_drain(self):
        result = summarize(self.trace, self.rows)
        self.assertEqual(result["retokenized_s"], 1.5)
        self.assertEqual(result["sum_abs_error"], 2)

    def test_incomplete(self):
        with self.assertRaises(ValueError):
            summarize(self.trace, self.rows[:1])
        self.rows[0]["before"] = 1
        with self.assertRaises(ValueError):
            summarize(self.trace, self.rows)

    def test_reject_mismatch(self):
        self.rows[1]["native"] = 6
        with self.assertRaises(ValueError):
            summarize(self.trace, self.rows)

    def test_empty_interval(self):
        self.trace["rows"][1]["start"] = 1
        with self.assertRaises(ValueError):
            summarize(self.trace, self.rows)
