"""Optional, in-process admission for independent single-turn requests.

Use on one event loop, before dispatch. Only resize from observed usable
capacity, never from desired replica counts. Does not start or stop replicas.
"""

import asyncio
import math
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass


@dataclass
class _Waiter:
    tokens: int | None
    arrival: float
    grant: asyncio.Future


class Admission:
    """One lease per outstanding stream. Queue order changes only on grant."""

    def __init__(self, policy="fifo", max_age=1.0, slots=1):
        if policy not in ("fifo", "short") or not math.isfinite(max_age) or max_age < 0:
            raise ValueError("invalid admission configuration")
        if type(slots) is not int or slots < 1:
            raise ValueError("positive serving capacity required")
        self.policy = policy
        self.max_age = max_age
        self.slots = slots
        self.version = 0
        self._active = set()
        self._waiting = {}

    @property
    def pending(self):
        return tuple(self._waiting)

    @property
    def active(self):
        return tuple(sorted(self._active))

    @property
    def idle(self):
        return not (self._active or self._waiting)

    @property
    def revision(self):
        return f"{self.policy}@{self.version}"

    def change(self, policy, expected):
        """CAS on the effective revision. Existing leases remain valid."""
        if (
            self.version != expected
            or policy not in ("fifo", "short")
            or policy == self.policy
        ):
            raise ValueError("stale, duplicate or unsupported revision")
        self.policy = policy
        self.version += 1
        return self.revision

    def resize(self, slots, expected):
        """Reduce by draining, increase by immediately granting pending work."""
        if self.version != expected or type(slots) is not int or slots < 1:
            raise ValueError("invalid capacity update")
        if slots != self.slots:
            self.slots = slots
            self.version += 1
            self._grant()
        return self.revision

    async def enter(self, ident, tokens):
        if (
            not isinstance(ident, str)
            or not ident
            or ident in self._active
            or ident in self._waiting
        ):
            raise ValueError("unique request id required")
        if not (self.policy == "fifo" and tokens is None) and (
            type(tokens) is not int or tokens <= 0
        ):
            raise ValueError("positive measured input token count required")
        future = asyncio.get_running_loop().create_future()
        self._waiting[ident] = _Waiter(tokens, time.monotonic(), future)
        self._grant()
        try:
            return await future
        except asyncio.CancelledError:
            self._waiting.pop(ident, None)
            if ident in self._active:
                self.leave(ident)
            raise

    def leave(self, ident):
        if ident not in self._active:
            raise ValueError("invalid release")
        self._active.remove(ident)
        self._grant()

    @asynccontextmanager
    async def lease(self, ident, tokens):
        revision = await self.enter(ident, tokens)
        try:
            yield revision
        finally:
            self.leave(ident)

    def _can_reorder(self, head, age):
        return self.policy == "short" and age < self.max_age

    def _grant(self):
        while len(self._active) < self.slots and self._waiting:
            key = next(iter(self._waiting))
            head = self._waiting[key]
            if all(
                w.tokens is not None for w in self._waiting.values()
            ) and self._can_reorder(head, time.monotonic() - head.arrival):
                key = min(self._waiting, key=lambda k: self._waiting[k].tokens)
            waiter = self._waiting.pop(key)
            if not waiter.grant.cancelled():
                self._active.add(key)
                waiter.grant.set_result(self.revision)


class ReadyCapacity:
    """Follow a single source of monotonic, fresh, ready generation snapshots.

    One serial lane per eligible replica. Expand after two confirmations.
    Keep one probe lane during zero-ready periods; Serve owns availability.
    Never use pending counts, nor write autoscaling targets.
    """

    def __init__(self, admission, limit):
        if type(limit) is not int or limit < 1 or admission.slots != 1:
            raise ValueError("start at one slot with a positive ceiling")
        self.admission = admission
        self.limit = limit
        self._seen = frozenset()
        self._stamp = -math.inf

    def observe(self, generations, stamp):
        if not math.isfinite(stamp) or stamp <= self._stamp:
            return self.admission.revision
        ready = frozenset(generations)
        if any(not isinstance(x, str) or not x for x in ready):
            raise ValueError("missing generation")
        current = self.admission.slots
        target = min(self.limit, max(1, len(ready)))
        if target > current and ready != self._seen:
            target = current
        self._stamp, self._seen = stamp, ready
        return self.admission.resize(target, self.admission.version)
