import unittest
from examples.r12_capacity import screen


class TestCapacity(unittest.TestCase):
    rows = [(i//16, i//16+1, 100) for i in range(200)]

    def test_counts_and_clock(self):
        other = [(a, b, 150) for a, b, _ in self.rows]
        d = screen(self.rows, other, [(3, 30), (1, 50)], [(2, 2), (0, 6)])
        self.assertAlmostEqual(d["ratio"], 1.5)
        self.assertAlmostEqual(d["seconds_to_save"], 3.25)
        self.assertAlmostEqual(d["fixed_service_ratio"], 1.56)
        self.assertAlmostEqual(d["mean_length"], 1.5)
        self.assertAlmostEqual(d["observed_cadence_ms"], 35)
        self.assertGreater(d["required_length"], 3)

    def test_reject(self):
        for rows in (self.rows[:-1], [(1, 1, 8)]*200, [(1, 2, 8)]*200):
            with self.assertRaises(ValueError):
                screen(rows, self.rows, [(1, 30)], [(1, 2)])
        for intervals, reports in [([], [(1, 2)]), ([(1, 30)], []),
                                   ([(1, 30)], [(3, 2)]), ([(1, float("nan"))], [(1, 2)])]:
            with self.assertRaises(ValueError):
                screen(self.rows, self.rows, intervals, reports)
