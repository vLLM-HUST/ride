import torch
from cachelayer import Cache


class BardVLTextDecoderLayer(torch.nn.Module):
    def forward(self, hidden_states, step, branch, layer):
        self.calls += 1
        y = hidden_states + step + 1
        # Distractors: prefix, closing and unsampled positions must not count.
        if branch:
            y[:, (0, 2, -1)] = -200
            if layer in (3, 6, 9) and step == 1:
                y[-1, 961] = -2  # batch slot 7, sampled position 15
            if layer in (10, 34) and step > 1:
                y[:, 1] = -(step + 1)
            if layer in (7, 8, 15) and step == 1:
                y[-1, 925] = -2  # one prefix + 28*32 + 28
            if layer in (12, 21) and step > 1:
                y[:, 133] = -(step + 1)  # one prefix + 4*32 + 4
        return y


@torch.inference_mode()
def test():
    layers = torch.nn.ModuleList(BardVLTextDecoderLayer() for _ in range(36)).eval()
    c = Cache(layers)
    x = torch.zeros((8, 1026, 1), dtype=torch.bfloat16)
    for mode in ('U','V'):
        try:
            c.begin(mode, 31)
        except ValueError:
            pass
        else:
            raise AssertionError('Wrong budget accepted')
    for mode in ('U', 'V', 'G', 'V', 'U'):
        if mode == 'G':
            c.drift = [[[None] + [0.] * 63 for i in range(36)] for b in range(2)]
        else:
            c.drift = None
        c.begin(mode, 32)
        for layer in layers:
            layer.calls = 0
        for t in range(64):
            use = t in range(2, 64, 2)
            protected = {33, 34} if mode == 'G' else {3, 6} if t == 2 else {10, 34}
            if mode == 'V':
                protected = {7, 8} if t == 2 else {12, 21}
            for b in range(2):
                assert c.enter(t, b) == 32 * use
                if use and mode in ('U', 'V'):
                    ids = [i - 1 for i in c.index.tolist()]
                    expected = list(range(0, 1024, 64)) if mode == 'U' else [
                        132,140,148,156,388,396,404,412,644,652,660,668,900,908,916,924]
                    assert ids == expected
                for i, m in enumerate(layers):
                    y = m(x[:1 if t == 0 else 8], t, b, i)
                    hit = use and i not in protected and 1 <= i <= 34
                    assert y.dtype == x.dtype and y[0, 65, 0].item() == t+1-int(hit)
                    if b:
                        assert y[0, 0, 0].item() == -200
        out = c.end()
        assert out['hits'] == 1984 and sum(m.calls for m in layers) == 2624
        assert not c.saved and c.index is None and not c.scores
        if mode in ('U','V'):
            i, j, absent = (8,33,14) if mode == 'U' else (14,20,8)
            assert len(out['scores']) == 31 and out['scores']['2'][i] == 2/128
            assert out['scores']['4'][j] == 2/16 and out['scores']['2'][absent] == 0.
            for step, scores in out['scores'].items():
                assert len(scores) == 34
                skip = sorted(range(1,35), key=lambda i: (-scores[i-1], i))[2:]
                assert sorted(skip) == out['plan'][step]
        else:
            assert 'scores' not in out
    for bad in ('stamp', 'nan', 'missing'):
        c.begin('V', 32)
        for t in range(2):
            for b in range(2):
                c.enter(t, b)
                for i, m in enumerate(layers):
                    m(x, t, b, i)
        if bad == 'stamp':
            c.saved[1, 9] = 0, x
        elif bad == 'nan':
            c.saved[0, 1][1][0, 133, 0] = float('nan')
        else:
            del c.saved[1, 9]
        try:
            c.enter(2, 0)
        except RuntimeError:
            pass
        else:
            raise AssertionError(bad)
        try:
            c.end()
        except RuntimeError:
            assert not c.saved and c.index is None
        else:
            raise AssertionError('partial run accepted')
    c.close()
    assert all('forward' not in vars(m) for m in layers)
    print('PASS U/V/G/V/U, CFG score, ties, all rows, token slice, no future steps, invalidation and cleanup')


if __name__ == '__main__':
    test()
