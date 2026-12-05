import hashlib
import json

import pytest

from await_final_service import EXPECTED, accept


def test_explicit_owner_and_hash_required(tmp_path):
    handoff=tmp_path/"final-handoff.json"
    raw=json.dumps(EXPECTED).encode()
    handoff.write_bytes(raw)
    assert accept(tmp_path) is None
    marker=tmp_path/"final-service-owner.json"
    sign=dict(EXPECTED,handoff_to="serving",released=True,final_handoff_sha256=hashlib.sha256(raw).hexdigest())
    marker.write_text(json.dumps(sign))
    assert accept(tmp_path)==hashlib.sha256(raw).hexdigest()
    marker.write_text(json.dumps(dict(sign,released=False)))
    with pytest.raises(ValueError,match="wrong resource owner"):
        accept(tmp_path)
    marker.write_text(json.dumps(sign))
    handoff.write_bytes(raw+b" ")
    with pytest.raises(ValueError,match="changed"):
        accept(tmp_path)
