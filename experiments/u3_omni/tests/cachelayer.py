"""Single-process, frozen U3 #43 experiment. G/C/D/U/V are approximate, never the default."""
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


def select_dynamic(drift, k):
    """Global budget on a frozen calibration grid, independent of current samples."""
    if k != 28:
        raise ValueError(k)
    plan = {t: set() for t in range(2, 64, 2)}
    ranked = []
    for t in plan:
        for layer in range(1, 35):
            scores = drift[0][layer][t], drift[1][layer][t]
            if not all(math.isfinite(v) and v >= 0 for v in scores):
                raise ValueError(('Invalid calibration score', t, layer))
            ranked.append((max(scores), t, layer))
    # Deterministic ties: earlier step, then earlier layer. Retain empty steps.
    for _, t, layer in sorted(ranked)[:31 * k]:
        plan[t].add(layer)
    return {t: frozenset(ls) for t, ls in plan.items()}


def select_late(drift, k):
    if k != 4:
        raise ValueError(k)
    # Zero-based. Each reuse has two *computed* predecessors for both arms.
    plan = {}
    for t in range(32, 64, 3):
        ranked = sorted((max(drift[0][i][t], drift[1][i][t]), i) for i in range(1, 35))
        plan[t] = frozenset(i for score, i in ranked[:k] if score <= 0.08)
    return plan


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
        self.index = None
        self.scores = {}
        self.metrics = []
        self.n = self.hits = 0
        self.expected_layer = 36

    def close(self):
        self._clear()
        self.stack.close()

    def begin(self, mode, k=0, *, late=False):
        if self.mode is not None or mode not in ('P', 'A', 'G', 'C', 'D', 'U', 'V'):
            raise RuntimeError('Missing end() or invalid mode')
        if mode in ('U', 'V') and (k != 32 or late):
            raise ValueError('Online selection requires k=32 and the alternating schedule')
        if mode == 'P':
            self.drift = None
        if mode in ('G', 'C', 'D') and self.drift is None:
            raise RuntimeError('Missing calibration')
        if mode == 'C' and not late:
            raise ValueError('Trend compensation requires two fresh predecessors')
        selector = select_late if late else select
        if mode == 'D':
            if late:
                raise ValueError('Cannot combine late and global schedules')
            selector = select_dynamic
        self.plan = selector(self.drift, k) if mode in ('G', 'C', 'D') else {}
        self.mode, self.k = mode, k

    def enter(self, step, branch):
        if self.mode in (None, 'A'):
            return 0
        if (step, branch) != divmod(self.n, 2) or self.n >= 128 or self.expected_layer != 36:
            raise RuntimeError((step, branch, self.n, self.expected_layer))
        if self.mode in ('U', 'V') and branch == 0 and step in range(2, 64, 2):
            self._choose(step)
        self.t, self.b = step, branch
        self.n += 1
        self.expected_layer = 0
        return len(self.plan.get(step, ()))

    def _choose(self, step):
        # Use only the most recent pair of *computed* CFG branches. One common
        # plan per B8 group, no individual sequence gets a different GEMM shape.
        if len(self.saved) != 68:
            raise RuntimeError('Incomplete CFG residuals')
        ref = self.saved[0, 1][1]
        if self.index is None:
            start = ref.size(1) - 1025
            if self.mode == 'V':
                # 32x32 raster in target-code order. One sample per 8x8 tile.
                centers = [start + 32*r + c for r in range(4, 32, 8) for c in range(4, 32, 8)]
                self.index = torch.tensor(centers, device=ref.device, dtype=torch.int32)
            else:
                self.index = torch.arange(start, start + 1024, 64, device=ref.device, dtype=torch.int32)

        def samples(branch):
            rows = []
            for i in range(1, 35):
                stamp, delta = self.saved[branch, i]
                if (stamp != step - 1 or delta.shape != ref.shape or delta.device != ref.device
                        or delta.dtype != torch.bfloat16 or delta.size(0) != 8):
                    raise RuntimeError('Wrong CFG cache age, shape, device or dtype')
                rows.append(delta.index_select(1, self.index))
            # Convert only the 16 sampled image positions per sequence.
            return torch.stack(rows).flatten(1).float()

        full, null = samples(0), samples(1)
        denom = full.square().sum(1) + null.square().sum(1) + 1e-12
        scores = ((full - null).square().sum(1) / denom).cpu().tolist()
        if not all(math.isfinite(v) for v in scores):
            raise RuntimeError('Nonfinite CFG metric')
        self.scores[str(step)] = scores
        protected = sorted(range(1, 35), key=lambda i: (-scores[i - 1], i))[:2]
        self.plan[step] = frozenset(range(1, 35)).difference(protected)
        for b in (0, 1):
            for i in protected:
                del self.saved[b, i]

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
                stamp, delta = self.saved.pop(key if self.mode in ('U', 'V') else (key, 1))
                if stamp != self.t - 1 or delta.shape != x.shape:
                    raise RuntimeError('Wrong cache age or shape')
                self.hits += 1
                if self.mode in ('G', 'D', 'U', 'V'):
                    return x + delta
                old_stamp, old = self.saved.pop((key, 2))
                if old_stamp != self.t - 2 or old.shape != x.shape:
                    raise RuntimeError('Wrong second cache age or shape')
                predicted = delta + 0.5 * (delta - old)
                return (x.float() + predicted).to(x.dtype)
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
            elif self.mode in ('U', 'V'):
                if 1 <= layer <= 34 and self.t in range(1, 63, 2):
                    self.saved[key] = self.t, y - x
            elif layer in self.plan.get(self.t + 1, ()):
                r = y - x if self.mode in ('G', 'D') else y.float() - x.float()
                self.saved[key, 1] = self.t, r
            elif self.mode == 'C' and layer in self.plan.get(self.t + 2, ()):
                self.saved[key, 2] = self.t, y.float() - x.float()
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
            if self.saved or self.hits != 2 * sum(map(len, self.plan.values())):
                raise RuntimeError(('Invalid hits', self.hits))
            out = dict(hits=self.hits, plan={str(t): sorted(ls) for t, ls in self.plan.items()})
            if self.mode in ('U', 'V'):
                if len(self.scores) != 31 or self.hits != 1984:
                    raise RuntimeError('Incomplete CFG metrics')
                out['scores'] = self.scores
            return out
        finally:
            self._clear()
