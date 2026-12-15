import importlib.util
import unittest
from ride.service_router import ServiceRouter


class ServiceRouterVerification(unittest.IsolatedAsyncioTestCase):
    def test_policy_validation(self):
        with self.assertRaises(ValueError):
            ServiceRouter("unknown", "revision")

    @unittest.skipUnless(importlib.util.find_spec("ray"), "requires Ray Serve 2.60")
    async def test_p2c_current_members_and_replacement(self):
        import ray
        if ray.__version__ != "2.60.0":
            self.skipTest("requires Ray Serve 2.60")
        router = ServiceRouter("p2c", "service")
        try:
            old = await router.choose([("a","a1",0,4),("b","b1",3,4)], {"prompt":"x"})
            self.assertEqual(old[0], "a")
            current = await router.choose([("a","a2",0,4),("b","b1",3,4)], {"prompt":"x"})
            self.assertEqual(current[0], "a")
            self.assertNotEqual(old[2], current[2])
            self.assertEqual(type(router.router).__name__, "PowerOfTwoChoicesRequestRouter")
        finally:
            router.close()
