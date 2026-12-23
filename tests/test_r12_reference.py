import unittest
from copy import deepcopy
from examples.r12_reference import screen


class Reference(unittest.TestCase):
    def setUp(self):
        self.left = [dict(case_id=str(i), judge_status="ok", correct=i < 36, solver_truncated=False)
                     for i in range(200)]
        self.right = deepcopy(self.left)

    def check(self, rate=2):
        return screen(self.left, self.right, reference_rate=1, trial_rate=rate)

    def test_loss_under_five_points(self):
        for i in range(9):
            self.right[i]["correct"] = False
        self.assertEqual(self.check(1.974216)["blockers"], ["throughput", "accuracy"])
        self.assertEqual(self.check()["blockers"], ["accuracy"])

    def test_equal_totals_incomplete(self):
        self.left[-1].update(judge_status="invalid", correct=None)
        self.assertEqual(self.check()["blockers"], ["grading_incomplete"])

    def test_private_only(self):
        self.assertEqual(self.check()["blockers"], [])
        self.assertFalse(self.check()["release_authorized"])
        self.assertEqual(self.check(1.999999)["blockers"], ["throughput"])

    def test_invalid_rate(self):
        for x in (True, float("nan"), 0, -1):
            with self.assertRaises(ValueError):
                self.check(x)

    def test_swapped_grades(self):
        self.right.reverse()
        with self.assertRaises(ValueError):
            self.check()
