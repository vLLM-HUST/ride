from copy import deepcopy
from unittest import TestCase

from examples.r12_pre_c24 import review


class PreC24(TestCase):
    def test_activity_boundary(self):
        base = dict(manifest="base", bindings={"mmlu-summary.json": "s"}, mmlu_accuracy=.5)
        trial = dict(base, manifest="trial", mmlu_accuracy=.495)
        one = dict(manifest="base", summary="s", quality_end=1, warmup_start=2, c24_start=3,
                   cases=[[str(i), "a", i < 100, False] for i in range(200)])
        two = deepcopy(one)
        two["manifest"] = "trial"
        two["cases"][99][1:3] = ["b", False]
        result = review([one, two], base, trial)
        self.assertEqual(result["lost"], 1)
        self.assertTrue(result["quality_regressed"])
        self.assertFalse(result["intervention_effect_identified"] or result["release_authorized"])
        for bad in [dict(two, quality_end=2.01), dict(two, summary="x"), dict(two, cases=two["cases"][::-1])]:
            with self.assertRaises(ValueError):
                review([one, bad], base, trial)
