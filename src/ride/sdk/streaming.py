"""Opt-in, single-event-loop FIFO admission for a streaming replica."""
from contextlib import asynccontextmanager

from .admission import Admission


class StreamAdmission:
    """Keep a lease until upstream closes. Only first content frees prefill credit.

    For d decodes the replica can admit up to min(limit, d + prefill) streams.
    Prefill credit grows by one per step decodes, subject to a hard maximum.
    Decreases drain existing leases without revoking them.
    """

    def __init__(self, *, limit, initial, maximum, step):
        if (any(type(v) is not int for v in (limit, initial, maximum, step))
                or not 1 <= initial <= maximum <= limit or step < 1):
            raise ValueError("Expected positive integer limits in ascending order")
        self._limit, self._initial = limit, initial
        self._maximum, self._step = maximum, step
        self.gate = Admission(policy="fifo", slots=initial)
        self._decoding = set()
        self.peak_streams = 0
        self.peak_prefill = 0

    def _resize(self):
        count = len(self._decoding)
        credits = min(self._maximum, self._initial + count // self._step)
        self.gate.resize(min(self._limit, count + credits), self.gate.version)

    def _record(self):
        active = set(self.gate.active)
        prefill = len(active - self._decoding)
        if (not self._decoding <= active or len(active) > self._limit
                or prefill > self._maximum):
            raise RuntimeError("Inconsistent streaming leases")
        self.peak_streams = max(self.peak_streams, len(active))
        self.peak_prefill = max(self.peak_prefill, prefill)

    @asynccontextmanager
    async def stream(self, ident):
        """Start client timing before entry. Mark the first nonempty content once."""
        revision = await self.gate.enter(ident, None)
        live = True

        def first_content():
            if not live or ident in self._decoding or ident not in self.gate.active:
                raise ValueError("Late or duplicate first token")
            self._decoding.add(ident)
            self._resize()
            self._record()

        try:
            self._record()
            yield revision, first_content
        finally:
            live = False
            self._decoding.discard(ident)
            # Shrink before leave grants a queued request.
            self._resize()
            self.gate.leave(ident)
            self._record()
