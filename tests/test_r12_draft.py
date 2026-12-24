import unittest
from examples.r12_draft import check_extents, check_mtp, matrix_components


class DraftTests(unittest.TestCase):
    def test_components(self):
        actual = matrix_components(347917, 32245, 32245, 49652656)
        self.assertEqual(sum(actual.values()), 44795285950464)
        self.assertEqual(len(actual), 9)

    def test_nested_populations(self):
        for xs in ((0, 1, 1, 2), (3, 1, 2, 3), (2, 2, 2, 1), (3, 2, True, 4)):
            with self.assertRaises(ValueError):
                matrix_components(*xs)

    def test_clocks_rejected(self):
        with self.assertRaises(ValueError):
            check_mtp(dict(formal=False, clock_eligible=True), {}, {})

    def test_refuse_mixed_extents(self):
        a = dict(formal=False, clock_eligible=False, release_authorized=False, source="a")
        with self.assertRaises(ValueError):
            check_extents(a, dict(a, source="b"), a)
