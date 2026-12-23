import unittest
from copy import deepcopy
from examples.r12_quality import audit_pair, compare, grades


class Trial(unittest.TestCase):
    def setUp(self):
        self.a = [dict(case_id=str(i), correct=i < 10, judge_status="ok",
                       solver_truncated=False) for i in range(48)]
        self.b = deepcopy(self.a)
        arm = dict(requests=[[str(i), "req"] for i in range(48)], peak=16,
                   rows=[dict(start=0, first=1, end=2, tokens=10, truncated=False)
                         for _ in range(48)], duration=2, token_s=240, output=480)
        self.trace = dict(control=arm, candidate=deepcopy(arm), formal=False, release_authorized=False)

    def run_pair(self):
        return audit_pair(self.trace, self.a, self.b, count=48)

    def test_no_promotion_on_gain(self):
        self.b[30]["correct"] = True
        self.assertFalse(self.run_pair()["release_authorized"])

    def test_loss_despite_acceleration(self):
        self.trace["control"].update(duration=3, token_s=160)
        self.b[0]["correct"] = False
        self.assertEqual(self.run_pair()["regressions"], ["accuracy"])

    def test_regrade(self):
        self.b[0].update(correct=None, judge_status="invalid")
        self.b[1].update(correct=False)
        self.b[28].update(correct=True)
        x = self.run_pair()["comparison"]
        self.assertEqual((x["candidate_unresolved"], x["losses"], x["gains"], x["changed"]),
                         (1, 2, 1, 3))

    def test_missing_and_wrong_count(self):
        with self.assertRaises(ValueError):
            compare(self.a, self.b, count=200)
        self.b.pop()
        with self.assertRaises(ValueError):
            self.run_pair()

    def test_rows(self):
        self.b.reverse()
        with self.assertRaises(ValueError):
            self.run_pair()
        self.b = self.a[:1] * 48
        with self.assertRaises(ValueError):
            self.run_pair()

    def test_bad_clock_and_invalid_score(self):
        self.trace["candidate"]["duration"] = 1
        with self.assertRaises(ValueError):
            self.run_pair()
        self.a[0]["correct"] = 1
        with self.assertRaises(ValueError):
            compare(self.a, self.b, count=48)

    def test_bad_digest(self):
        with self.assertRaises(ValueError):
            grades(__file__, "0" * 64)
