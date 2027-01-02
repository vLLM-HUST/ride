import copy
import torch
from cachelayer import Cache, select, select_dynamic


class BardVLTextDecoderLayer(torch.nn.Module):
    def forward(self, hidden_states, shift):
        self.calls += 1
        return hidden_states + shift


@torch.inference_mode()
def test():
    # Independent calibration. Large t in either CFG branch makes a location expensive.
    drift = [[[None] + [float(t) if b else 0. for t in range(1, 64)]
              for i in range(36)] for b in range(2)]
    original = copy.deepcopy(drift)
    g = select(drift, 28)
    d = select_dynamic(drift, 28)
    assert all(ls == set(range(1, 29)) for ls in g.values())
    assert all(d[t] == set(range(1, 35)) for t in range(2, 52, 2))
    assert d[52] == set(range(1, 19)) and all(not d[t] for t in range(54, 64, 2))
    assert len(d) == 31 and sum(map(len, d.values())) == 868
    assert select_dynamic(drift[::-1], 28) == d
    updated = copy.deepcopy(drift)
    updated[0][1][2] = 999.
    swapped = select_dynamic(updated, 28)
    assert 1 not in swapped[2] and 19 in swapped[52]
    updated[1][1][2] = float('nan')
    try:
        select_dynamic(updated, 28)
    except ValueError:
        pass
    else:
        raise AssertionError('NaN not rejected')
    layers = torch.nn.ModuleList(BardVLTextDecoderLayer() for _ in range(36)).eval()
    c = Cache(layers)
    x = torch.zeros((8, 1026, 1), dtype=torch.bfloat16)
    c.drift = drift
    for mode, plan in [('G', g), ('D', d), ('D', d), ('G', g)]:
        for layer in layers:
            layer.calls = 0
        c.begin(mode, 28)
        assert c.plan == plan
        for t in range(64):
            chosen = plan.get(t, ())
            for b in range(2):
                assert c.enter(t, b) == len(chosen)
                for i, m in enumerate(layers):
                    delta = 1 + t + b * 80
                    result = m(x[:1 if t == 0 else 8], delta)
                    assert result.dtype == x.dtype and result[-1, 1, 0].item() == delta - int(i in chosen)
        out = c.end()
        assert out['hits'] == 1736 and sum(m.calls for m in layers) == 36*128 - 1736
        assert out['plan'] == {str(t): sorted(ls) for t, ls in plan.items()}
        assert not c.saved and c.drift == original
    c.close()
    assert all('forward' not in vars(m) for m in layers)
    print('PASS CPU synthetic GDDG, 1736 hits each, worst CFG, ties, empty/full, BF16, age, replay and cleanup')


if __name__ == '__main__':
    test()
