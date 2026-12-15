import unittest
from ride.route_guard import Inflight, require_route

class RouteTests(unittest.TestCase):
    def test_load(self):
        ledger=Inflight()
        ledger.accept('a','1',200)
        ledger.accept('b','2',70)
        self.assertEqual(ledger.lighter('a','b',1,1),'b')
        self.assertIsNone(ledger.lighter('a','b',1,0))
        self.assertIsNone(ledger.lighter('a','b',2,2))
        ledger.finish('a','1')
        ledger.finish('a','1')
        self.assertIsNone(ledger.lighter('a','b',1,1))
        ledger.accept('a','3',None)
        self.assertIsNone(ledger.lighter('a','b',1,1))
        ledger.finish('b','2')
        ledger.finish('a','3')
        self.assertEqual(ledger.total,0)

    def test_identity(self):
        with self.assertRaises(RuntimeError):
            require_route('prefix','PowerOfTwoChoicesRequestRouter','None')
        with self.assertRaises(RuntimeError):
            require_route('bounded','PrefixCacheAffinityRouter','inf')
        require_route('bounded','PrefixCacheAffinityRouter','0')

    def test_live_handle(self):
        from types import SimpleNamespace as Obj
        from ride.route_guard import verify_handle
        Prefix = type('PrefixCacheAffinityRouter', (), {'_imbalanced_threshold': 0})
        owner = Obj(request_router=Prefix(), _request_router_class=Prefix)
        handle = Obj(_router=Obj(_asyncio_router=owner))
        self.assertEqual(verify_handle(handle, 'bounded')['gap'], '0')
        with self.assertRaises(RuntimeError):
            verify_handle(handle, 'prefix')
        owner._request_router_class = type('PrefixCacheAffinityRouter', (), {})
        with self.assertRaises(RuntimeError):
            verify_handle(handle, 'bounded')
