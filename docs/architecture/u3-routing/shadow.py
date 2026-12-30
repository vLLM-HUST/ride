"""One node, read-only choice. No HTTP history or hindsight labels as input."""

from __future__ import annotations
from dataclasses import dataclass


@dataclass(frozen=True)
class State:
    epoch: int
    seq: int
    received_ms: int
    age_bound_ms: int  # transport + sampling lag upper bound on receipt
    pending: int  # includes running
    reserved: int  # unacknowledged grants, disjoint from pending
    eligible: bool = True
    remaining_ms: int | None = None  # current job only, predicted on controller clock


class Shadow:
    def __init__(self, epoch, size=8):
        self.epoch, self.size, self.states = epoch, size, {}

    def receive(self, i, s):
        if s.epoch != self.epoch or not 0 <= i < self.size:
            return False
        if (
            min(s.seq, s.received_ms, s.age_bound_ms, s.pending, s.reserved) < 0
            or s.pending + s.reserved > 4
        ):
            return False
        if i in self.states and (
            s.seq <= self.states[i].seq or s.received_ms < self.states[i].received_ms
        ):
            return False
        self.states[i] = s
        return True

    def choose(self, now, ttl, turn=0, progress=False):
        if len(self.states) != self.size:
            return None
        candidates = {}
        for i, s in self.states.items():
            age = now - s.received_ms
            if age < 0 or age + s.age_bound_ms > ttl:
                return None
            d = s.pending + s.reserved
            if s.eligible and d < 4:
                candidates[i] = d
        if not candidates:
            return None
        depth = min(candidates.values())
        tied = [i for i, d in candidates.items() if d == depth]
        use = (
            progress
            and depth > 0
            and all(
                self.states[i].pending > 0
                and self.states[i].remaining_ms is not None
                and self.states[i].remaining_ms >= 0
                for i in tied
            )
        )

        def key(i):
            s = self.states[i]
            return (
                max(0, s.remaining_ms - (now - s.received_ms)) if use else 0,
                (i - turn) % self.size,
            )

        return min(tied, key=key)
