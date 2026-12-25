import unittest

from ride.sdk.long_prefill import prefer_finish


class TestFinish(unittest.TestCase):
    def setUp(self):
        self.inputs = dict(step=5, budget=3072, decodes=[("d", 3)],
                           prefills=[("x", 5000, True, False), ("y", 3069, True, False),
                                     ("z", 3069, True, False), ("wait", 32768, True, True)],
                           residents={"x": (32768, 0), "y": (32768, 2), "z": (32768, 1)},
                           slots=1, native="x")

    def test_fit_and_rotation(self):
        for budget in (3072, 4096):
            picked = [prefer_finish(**dict(self.inputs, step=i, budget=budget)) for i in range(6)]
            self.assertEqual(picked, ["x", "x", "z", "x", "x", "z"])
        self.assertEqual(prefer_finish(**dict(self.inputs, decodes=[("d", 4)])), "x")

    def test_no_admission_or_short_work_override(self):
        for patch in (dict(slots=0), dict(budget=2048), dict(residents={}),
                      dict(residents=dict(self.inputs["residents"], x=(16384, 0))),
                      dict(prefills=self.inputs["prefills"] + [("q", 256, True, False)]),
                      dict(prefills=self.inputs["prefills"][:3])):
            self.assertEqual(prefer_finish(**dict(self.inputs, **patch)), "x")
