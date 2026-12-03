import hashlib
import json
import shlex
from unittest.mock import MagicMock, patch

import pytest

from ride.serve_model import Adapter


def sample(tmp_path):
    from pathlib import Path
    path = tmp_path / "app.json"
    path.write_bytes((Path(__file__).resolve().parents[1]/"examples/serve-dual.json").read_bytes())
    config = json.loads(path.read_bytes())
    return dict(id=config["id"], endpoint=config["endpoint"], model="qwen-7b",
                configuration=str(path),configuration_sha256=hashlib.sha256(path.read_bytes()).hexdigest())


def test_launch_rejects_drift_and_wrong_binding(tmp_path):
    spec=sample(tmp_path)
    assert shlex.split(Adapter.command(spec)) == ["python","-m","ride.serve_model",spec["configuration"],spec["configuration_sha256"]]
    for change in ({"endpoint":"http://wrong.invalid"},{"id":"another"},{"configuration_sha256":"old"}):
        with pytest.raises(ValueError):
            Adapter.command({**spec,**change})


def test_ready_requires_exact_catalog(tmp_path):
    spec=sample(tmp_path)
    for ids, ready in ((["qwen-7b"],False),(["qwen-7b","qwen-0.5b"],True)):
        response=MagicMock()
        response.__enter__.return_value.read.return_value=json.dumps({"data":[{"id":i} for i in ids]}).encode()
        with patch("ride.serve_model.urlopen",return_value=response):
            assert Adapter.probe(spec)["model_ready"] is ready
