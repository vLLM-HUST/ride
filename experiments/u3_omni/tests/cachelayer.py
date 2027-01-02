"""Single-process, frozen U3 #43 experiment. G is approximate, never the default."""
from contextlib import ExitStack
from unittest.mock import patch
import math
import torch


def select(drift, k):
    if not 1 <= k <= 34:
        raise ValueError(k)
    # Rank by the worse CFG branch. Step and layer indices start at zero.
    return {t: frozenset(sorted(range(1, 35),
                key=lambda l: max(drift[b][l][t] for b in (0, 1)))[:k])
            for t in range(2, 64, 2)}


class Cache:
    def __init__(self, model):
        self.stack = ExitStack()
        self.mode = None
        self.drift = None
        self.plan = {}
        self._clear()
        layers = [m for m in model.modules() if type(m).__name__ == 'BardVLTextDecoderLayer']
        if len(layers) != 36 or any(m.training for m in layers):
            raise ValueError('Expected 36 frozen U3 decoder layers')
        try:
            for i, m in enumerate(layers):
                self.stack.enter_context(patch.object(m, 'forward', self._wrap(i, m.forward)))
        except BaseException:
            self.close()
            raise

    def _clear(self):
        self.mode = None
        self.saved = {}
        self.metrics = []
        self.n = self.hits = 0
        self.expected_layer = 36

    def close(self):
        self._clear()
        self.stack.close()

    def begin(self, mode, k=0):
        if self.mode is not None or mode not in ('P', 'A', 'G'):
            raise RuntimeError('Missing end() or invalid mode')
        if mode == 'P':
            self.drift = None
        if mode == 'G' and self.drift is None:
            raise RuntimeError('Missing calibration')
        self.plan = select(self.drift, k) if mode == 'G' else {}
        self.mode, self.k = mode, k

    def enter(self, step, branch):
        if self.mode in (None, 'A'):
            return 0
        if (step, branch) != divmod(self.n, 2) or self.n >= 128 or self.expected_layer != 36:
            raise RuntimeError((step, branch, self.n, self.expected_layer))
        self.t, self.b = step, branch
        self.n += 1
        self.expected_layer = 0
        return len(self.plan.get(step, ()))

    def _wrap(self, layer, original):
        def run(hidden_states, *args, **kwargs):
            if self.mode in (None, 'A'):
                return original(hidden_states, *args, **kwargs)
            x = hidden_states
            if (self.expected_layer != layer or torch.is_grad_enabled() or
                    x.ndim != 3 or x.dtype != torch.bfloat16 or x.size(1) < 1025 or
                    kwargs.get('past_key_values') is not None or kwargs.get('use_cache')):
                raise RuntimeError(('Unrecognized decoder state', layer, self.expected_layer, x.shape, x.dtype))
            self.expected_layer += 1
            key = self.b, layer
            if layer in self.plan.get(self.t, ()):
                stamp, delta = self.saved.pop(key)
                if stamp != self.t - 1 or delta.shape != x.shape:
                    raise RuntimeError('Wrong cache age or shape')
                self.hits += 1
                return x + delta
            y = original(x, *args, **kwargs)
            if y.dtype != x.dtype or y.shape != x.shape:
                raise RuntimeError('Unexpected decoder output')
            if self.mode == 'P':
                # #43 sequence = prefix, 1024 target codes, closing token.
                r = y[0, -1025:-1].float() - x[0, -1025:-1].float()
                if self.t:
                    prev = self.saved[key]
                    self.metrics.append(((r - prev).square().sum() /
                                         prev.square().sum().clamp_min(1e-24)).sqrt())
                self.saved[key] = r
            elif layer in self.plan.get(self.t + 1, ()):
                self.saved[key] = self.t, y - x
            return y
        return run

    def end(self):
        try:
            if self.mode == 'A':
                return dict(hits=0)
            if self.n != 128 or self.expected_layer != 36:
                raise RuntimeError(('Incomplete sequence', self.n, self.expected_layer))
            if self.mode == 'P':
                # The only device-to-host metric transfer is after all steps.
                raw = torch.stack(self.metrics).reshape(63, 2, 36).permute(1, 2, 0).cpu().tolist()
                if not all(math.isfinite(x) for branch in raw for layer in branch for x in layer):
                    raise RuntimeError('Nonfinite layer metric')
                self.drift = [[[None] + layer for layer in branch] for branch in raw]
                return dict(hits=0, drift=self.drift)
            if self.saved or self.hits != 62 * self.k:
                raise RuntimeError(('Invalid hits', self.hits))
            return dict(hits=self.hits, plan={str(t): sorted(ls) for t, ls in self.plan.items()})
        finally:
            self._clear()
