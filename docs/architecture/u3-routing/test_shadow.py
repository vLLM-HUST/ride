from shadow import State, Shadow
import unittest


class Test(unittest.TestCase):
    def setUp(self):
        self.r = Shadow(1, 2)
        self.r.receive(0, State(1, 2, 10, 2, 1, 0, True, 50))

    def test_missing_stale(self):
        self.assertIsNone(self.r.choose(10, 20))
        self.r.receive(1, State(1, 1, 10, 2, 1, 0))
        self.assertIsNone(self.r.choose(29, 20))
        self.assertIsNone(self.r.choose(9, 20))

    def test_epoch_order(self):
        for e, q in [(0, 3), (1, 2), (1, 1)]:
            self.assertFalse(self.r.receive(0, State(e, q, 11, 1, 0, 0)))

    def test_idle(self):
        self.r.receive(1, State(1, 1, 10, 2, 0, 0))
        self.assertEqual(self.r.choose(10, 20, progress=True), 1)

    def test_reservation(self):
        self.r.receive(1, State(1, 1, 10, 2, 1, 1, True, 1))
        self.assertEqual(self.r.choose(10, 20, turn=1, progress=True), 0)

    def test_progress(self):
        self.r.receive(1, State(1, 1, 10, 2, 1, 0, True, 5))
        self.assertEqual(self.r.choose(10, 20), 0)
        self.assertEqual(self.r.choose(10, 20, progress=True), 1)

    def test_capacity(self):
        self.r.receive(0, State(1, 3, 10, 2, 3, 1))
        self.r.receive(1, State(1, 1, 10, 2, 0, 0, False))
        self.assertIsNone(self.r.choose(10, 20))
