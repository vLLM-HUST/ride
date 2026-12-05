import hashlib
import json
from pathlib import Path
import shutil

import pytest

from verify_interruption import verify


RAW = Path(__file__).resolve().parent / "evidence/trace7-evidence"


def test_real_interrupted_request():
    assert verify(RAW)["request_ledger"] == {"sqlite_unknown": 1, "live_unknown": 1, "inflight": 0}


@pytest.mark.parametrize("fields,reason", [
    ({"submitted_id": "different-client-request"}, "missing stream identity"),
    ({"finished": "stop", "done": True, "usage": {"completion_tokens": 1}}, "complete generation"),
])
def test_semantic_mismatch_even_for_consistent_file_digests(tmp_path, fields, reason):
    shutil.copytree(RAW, tmp_path, dirs_exist_ok=True)
    rel = "trace7r2/interrupted-stream.json"
    stream, manifest = tmp_path / rel, tmp_path / "manifest.json"
    payload = json.loads(stream.read_bytes())
    stream.write_text(json.dumps({**payload, **fields}))
    hashes = json.loads(manifest.read_bytes())
    hashes["sha256"][rel] = hashlib.sha256(stream.read_bytes()).hexdigest()
    manifest.write_text(json.dumps(hashes))
    with pytest.raises(ValueError, match=reason):
        verify(tmp_path)
