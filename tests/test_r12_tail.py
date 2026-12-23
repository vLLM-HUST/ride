import unittest
from copy import deepcopy
from examples.r12_tail import breakdown, paired_latency


class Truncation(unittest.TestCase):
    def setUp(self):
        self.before = [dict(case_id=str(i), correct=True, judge_status="ok",
                            solver_truncated=False) for i in range(48)]
        self.after = deepcopy(self.before)
        arm = dict(requests=[[str(i), "req"] for i in range(48)], peak=16,
                   rows=[dict(start=0, first=1, end=2, tokens=10, truncated=False)
                         for _ in range(48)], duration=2, token_s=240, output=480)
        self.clock = dict(control=arm, candidate=deepcopy(arm), formal=False, release_authorized=False)
        self.flow = dict(control=dict(retokenized_s=180., native=480),
                         candidate=dict(retokenized_s=198., native=480),
                         formal=False, release_authorized=False)

    def review(self):
        return breakdown(self.clock, self.flow, self.before, self.after, count=48)

    def test_existing_truncation_is_not_new(self):
        for i in (1, 2, 3):
            self.after[i]["correct"] = False
        for i in (1, 2):
            self.after[i]["solver_truncated"] = self.clock["candidate"]["rows"][i]["truncated"] = True
        self.before[1]["solver_truncated"] = self.clock["control"]["rows"][1]["truncated"] = True
        result = self.review()
        self.assertEqual(result["losses"], [1, 2, 3])
        self.assertEqual(result["candidate_truncated_losses"], [1, 2])
        self.assertEqual(result["newly_truncated_losses"], [2])
        self.assertAlmostEqual(result["estimated_pre_drain_ratio"], 1.1)
        self.assertFalse(result["release_authorized"])

    def test_wrong_volume(self):
        self.flow["candidate"]["native"] -= 1
        with self.assertRaises(ValueError):
            self.review()

    def test_no_nonfinite_rate(self):
        self.flow["candidate"]["retokenized_s"] = float("nan")
        with self.assertRaises(ValueError):
            self.review()


class FirstWindow(unittest.TestCase):
    def setUp(self):
        rows = [dict(id=str(i), start=0, first=i, end=30, source=str(i), output="a", prompt=32000)
                for i in range(19)]
        more = deepcopy(rows)
        more.extend([dict(rows[0], id="19", first=19), dict(rows[0], id="20", first=20)])
        more[1]["first"] = 24
        self.doc = dict(base=dict(rows=rows), ride=dict(rows=more), common_ids=19,
                        identical_output=19, formal=False, release_authorized=False)

    def test_different_ranks(self):
        out = paired_latency(self.doc)
        self.assertEqual(out["base"]["initial_p95_s"], 18)
        self.assertEqual(out["ride"]["initial_p95_s"], 20)
        self.assertEqual(out["ride"]["initial_p99_s"], 24)
        self.assertEqual(out["common"]["largest_increase_s"], 23)

    def test_source(self):
        self.doc["ride"]["rows"][1]["source"] = "changed"
        with self.assertRaises(ValueError):
            paired_latency(self.doc)

    def test_duplicates(self):
        self.doc["ride"]["rows"][1]["id"] = "0"
        with self.assertRaises(ValueError):
            paired_latency(self.doc)
