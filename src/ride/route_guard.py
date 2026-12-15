"""Deployment-bound Serve LLM routing choices. No Ray dependency at management import."""
from collections import defaultdict

_PREFIX = 'ray.llm._internal.serve.routing_policies.prefix_aware.prefix_aware_router.PrefixCacheAffinityRouter'


def deployment_options(policy):
    if policy == 'p2c':
        return {}
    if policy not in ('prefix', 'bounded', 'guard'):
        raise ValueError('Unknown route policy')
    cls = 'ride.ray_route.GuardedPrefixRouter' if policy == 'guard' else _PREFIX
    return dict(request_router_config=dict(
        request_router_class=cls,
        request_router_kwargs={} if policy == 'prefix' else {'imbalanced_threshold': 0}))


def require_route(policy, actual, gap):
    deployment_options(policy)
    cls = {'p2c':'PowerOfTwoChoicesRequestRouter', 'guard':'GuardedPrefixRouter'}.get(
        policy, 'PrefixCacheAffinityRouter')
    expected = {'p2c':'None', 'prefix':'inf'}.get(policy, '0')
    if actual != cls or str(gap) != expected:
        raise RuntimeError(f'Routing mismatch: {policy} resolved to {actual} with gap {gap}')


class Inflight:
    """Local load on one router event loop, scoped by replica generation."""
    def __init__(self):
        self._rows = defaultdict(dict)

    @property
    def total(self):
        return sum(len(group) for group in self._rows.values())

    def accept(self, replica, key, size):
        self._rows[replica][key] = size

    def finish(self, replica, key):
        rows = self._rows.get(replica)
        if rows is not None:
            rows.pop(key, None)
            if not rows:
                del self._rows[replica]

    def forget(self, replica):
        self._rows.pop(replica, None)

    def lighter(self, a, b, qa, qb):
        if not qa or qa != qb:
            return None
        loads = []
        for replica in (a, b):
            group = self._rows.get(replica, {})
            if len(group) != qa or not all(group.values()):
                return None
            loads.append(sum(group.values()))
        if max(loads) >= 2 * min(loads):
            return a if loads[0] < loads[1] else b
        return None


def verify_handle(handle, policy):
    """Fail closed after warm-up, before serving traffic on this Serve handle."""
    owner = handle._router._asyncio_router
    router = owner.request_router
    if type(router) is not owner._request_router_class:
        raise RuntimeError('Live router instance differs from the resolved class')
    actual = type(router).__name__
    gap = str(getattr(router, '_imbalanced_threshold', None))
    require_route(policy, actual, gap)
    return dict(actual=actual, gap=gap, module=type(router).__module__)
