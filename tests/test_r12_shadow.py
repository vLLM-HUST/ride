import unittest
from examples.r12_shadow import effects
from examples.r12_controller import ramp_c24


class Replay(unittest.TestCase):
    def test_distinct_effects(self):
        self.assertEqual(ramp_c24().gate.slots, 6)
        a = [0, 1, 98, "other_request", 2, 2, 0., 1., 0., 0.]
        b = [0, 1, 99, "unseen", 2, 2, 1., 3., 0., 0.]
        m = dict(extra_other_request=1, retained_extra_other_request=1,
                 extra_unseen=1, retained_extra_unseen=1, delta_2_kept_2=1)
        result = effects([a, b], m, 1)
        self.assertEqual((result["responsive"], result["both"], result["rows"],
                          result["retained_foreign_responsive"], result["changed"]), (2, 1, 1, 1, 0))
        for pair in ([a], [a, a], [a, b[:-1] + [2.]], [a, b[:2] + [100] + b[3:]],
                     [a, b[:-1] + [float("nan")]]):
            with self.assertRaises(ValueError):
                effects(pair, m, 1)
        with self.assertRaises(ValueError):
            effects([a, b], dict(m, extra_unseen=2), 1)
