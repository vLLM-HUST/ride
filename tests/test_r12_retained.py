import unittest
from examples.r12_retained import check_wave


class Tail(unittest.TestCase):
    def run_wave(self, wave=8, stopped=True, emits=False):
        return check_wave(wave, 9, 3, 4, 0, finished=True, stopped=stopped, emits=emits)

    def test_post_stop(self):
        self.assertEqual(self.run_wave(), dict(executed=4, retained=0, discarded=3,
                                               padding=1, after_stop=True))

    def test_must_explain(self):
        for args in (dict(wave=7), dict(stopped=False), dict(emits=True)):
            with self.assertRaises(ValueError):
                self.run_wave(**args)

    def test_partial(self):
        x = check_wave(4, 9, 3, 4, 2, finished=False, stopped=False, emits=True)
        self.assertEqual(x["retained"] + x["discarded"] + x["padding"], x["executed"])
