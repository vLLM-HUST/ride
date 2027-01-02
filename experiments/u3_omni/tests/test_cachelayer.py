import torch
from cachelayer import Cache, select, select_late


class BardVLTextDecoderLayer(torch.nn.Module):
    def forward(self, hidden_states, shift):
        y = hidden_states + shift
        y[:, 0] = y[:, -1] = 300 * shift
        return y


@torch.inference_mode()
def test():
    layers = torch.nn.ModuleList(BardVLTextDecoderLayer() for _ in range(36)).eval()
    c = Cache(layers)
    x = torch.zeros((8, 1026, 1), dtype=torch.bfloat16)
    for mode in ['P', 'A', 'G', 'G']:
        c.begin(mode, 4)
        for t in range(64):
            for b in range(2):
                use = mode == 'G' and t > 0 and t % 2 == 0
                assert c.enter(t, b) == 4 * use
                for i, m in enumerate(layers):
                    delta = 1 + t + b * 80
                    result = m(x[:1 if t == 0 else 8], delta)
                    assert result[-1, 1, 0].item() == delta - int(use and 1 <= i <= 4)
        out = c.end()
        if mode == 'P':
            assert out['drift'][0][0][:2] == [None, 1.0]
            assert abs(out['drift'][1][35][1] - 1/81) < 1e-6
            out['drift'][1][1][2] = 42
            assert select(out['drift'], 1)[2] == {2}
            out['drift'][1][1][2] = out['drift'][1][2][2]
        if mode == 'G':
            assert out['hits'] == 248 and len(out['plan']) == 31
    c.begin('G', 1)
    c.enter(0, 0)
    try:
        c.enter(0, 1)
    except RuntimeError:
        pass
    else:
        raise AssertionError
    c.close()
    assert all('forward' not in vars(m) for m in layers)
    print('PASS: CPU synthetic P/A/G, distinct CFG, drift, age, repeated runs, order guard and cleanup')


@torch.inference_mode()
def test_late():
    layers = torch.nn.ModuleList(BardVLTextDecoderLayer() for _ in range(36)).eval()
    c = Cache(layers)
    x = torch.zeros((8, 1026, 1), dtype=torch.bfloat16)
    plans = []
    for mode in 'PAGCCG':
        c.begin(mode, 4, late=True)
        for t in range(64):
            for b in range(2):
                selected = set()
                if mode in 'GC' and t in range(32, 64, 3):
                    selected = {32: {1, 3}, 35: set()}.get(t, {1, 2, 3, 4})
                assert c.enter(t, b) == len(selected)
                for i, m in enumerate(layers):
                    delta = 1 + t + b * 30
                    result = m(x[:1 if t == 0 else 8], delta)
                    expected = delta - (1 if mode == 'G' else 0.5) * (i in selected)
                    assert result.dtype == x.dtype and result[-1, 1, 0].item() == expected
        out = c.end()
        if mode == 'P':
            d = out['drift']
            assert d[0][0][:2] == [None, 1.0]
            assert abs(d[1][35][1] - 1/31) < 1e-6
            for j in range(1, 35):
                d[1][j][32] = 0.08 if j in (1, 3) else 0.08001
                d[0][j][35] = 0.1
            assert select_late(d, 4)[32] == {1, 3}
        if mode in 'GC':
            assert out['hits'] == 76 and len(out['plan']) == 11
            plans.append(out['plan'])
    assert all(p == plans[0] for p in plans)
    c.begin('G', 4, late=True)
    c.enter(0, 0)
    try:
        c.enter(0, 1)
    except RuntimeError:
        pass
    else:
        raise AssertionError
    c.close()
    assert all('forward' not in vars(m) for m in layers)
    print('PASS CPU P/A/G/C, sparse and empty plans, CFG cutoff, trend, timestamps, replay and cleanup')


if __name__ == '__main__':
    test()
    test_late()
