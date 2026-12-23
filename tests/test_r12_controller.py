import unittest

from examples.r12_controller import c24, select
from ride.sdk import objects
from ride.sdk.streaming import StreamAdmission


class TestProgram(unittest.TestCase):
    def test_limits(self):
        for args in ((24, 4, 8, 0), (24, 9, 8, 4), (8, 0, 2, 1),
                     (4, 4, 5, 1), (24, True, 8, 4)):
            with self.assertRaises(ValueError):
                StreamAdmission(limit=args[0], initial=args[1], maximum=args[2], step=args[3])

    def test_action(self):
        model = "qwen3.5-9b"
        snap = objects.make_snapshot("Program", model, "v1", "engine", "v1", "digest",
                                     dict(model=model, tp=2, mtp=2), {})
        for label in ("seat72", "one", "slice2048", "mc2down3072", "mc2down4096", "turns", "gdn-tiles", "gate-rows", "value64", "value-span", "value-stripe", "original"):
            action = select(snap, label)
            self.assertEqual(action["parameters"], {"profile": label})
            self.assertEqual(action["expected_resource_version"], "digest")
            self.assertEqual(action, select(snap, label))
        for bad in ("unknown", "shared-stream", "mc2down"):
            with self.assertRaises(ValueError):
                select(snap, bad)
        for bad in (dict(snap, owner_uid="stale"), dict(snap, owner_id="other"),
                    dict(snap, state=dict(snap["state"], mtp=3))):
            with self.assertRaises(ValueError):
                select(bad, "seat72")

    def test_cap(self):
        self.assertEqual(c24(fixed=True).gate.slots, 8)
        self.assertEqual(c24().gate.slots, 4)
