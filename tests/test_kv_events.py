import pytest
from ride.kv_events import Mirror


def test_checkpoint_ownership():
    m = Mirror()
    t = [1] * 128
    assert len(m.apply(1, True, [[1, 11, t]])) == 1
    assert not m.apply(2, False, [[2, 12, t]])
    assert not m.apply(2, False, [[2, 12, t]])
    with pytest.raises(ValueError):
        m.apply(4, False, [[4, 12, []]])
    assert not m.apply(3, False, [[3, 11, []]])
    assert m.apply(4, False, [[4, 12, []]])[0][0] == "BlockRemoved"
    assert not m.blocks
    assert not m.apply(7, True, [[7, 15, t + t]])
    assert len(m.apply(8, False, [[8, 14, t]])) == 2
    assert len(m.apply(9, False, [[9, 14, []]])) == 2
