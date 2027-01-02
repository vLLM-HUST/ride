import torch
from cachelayer import Cache, select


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


if __name__ == '__main__':
    test()
