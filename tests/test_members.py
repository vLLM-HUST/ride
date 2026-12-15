import unittest
from ride.sdk.members import check_transfer, inventory, transition


class Members(unittest.TestCase):
    def test_scope(self):
        rows = [
            dict(
                worker_id=w,
                instance_id=w + "1",
                models=[w],
                status="healthy",
                available=True,
            )
            for w in ("a", "b")
        ]
        members = inventory("g", rows, {"a": "one", "b": "two"}, {"a"}, set())
        a, b = members
        self.assertEqual(a["object"]["kind"], "Instance")
        self.assertTrue(transition(a, "a1", "one", "drain"))
        for target, inst, epoch in [
            (a, "a1", "old"),
            (a, "x", "one"),
            (b, "b1", "two"),
        ]:
            with self.assertRaises(ValueError):
                transition(target, inst, epoch, "drain")
        with self.assertRaisesRegex(ValueError, "incompatible"):
            check_transfer(a, b)
        with self.assertRaises(NotImplementedError):
            check_transfer(a, a)

    def test_existing_router(self):
        from ride.service_router import ServiceRouter

        with self.assertRaises(ValueError):
            ServiceRouter("unqualified", "a")
