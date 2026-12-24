import unittest
from examples.r12_checks import check_shards


class Markers(unittest.TestCase):
    def setUp(self):
        self.lines = [f"R12_SHARD_ACTIVE {r} 251392" for r in (0, 1)]
        self.lines += [f"R12_SHARD_CHECK {r} {n} 251392" for r in (0, 1) for n in (1024, 5120)]
        self.pair = "R12_SHARD_CHECKR12_SHARD_CHECK  01  88  251392251392"

    def test_split(self):
        lines = self.lines + [f"R12_SHARD_CHECK {r} 8 251392" for r in (0, 1)]
        self.assertEqual(check_shards(lines, 251392)["merged"], [])

    def test_pair(self):
        for order in ("01", "10"):
            lines = self.lines + [self.pair.replace("01", order)]
            self.assertEqual(check_shards(lines, 251392)["merged"], [8])

    def test_missing_malformed_and_duplicate(self):
        for rows in ([], [self.pair[:-1]], [self.pair.replace("01", "11")],
                     [self.pair.replace("88", "89")], [self.pair, self.pair],
                     [self.pair, "TP2 winner mismatch"], [self.pair, "R12_SHARD_CHECK 0 8 251392"]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                check_shards(self.lines + rows, 251392)
