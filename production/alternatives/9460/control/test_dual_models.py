import hashlib
import json
from pathlib import Path
import pytest
from ride.serve_model import Adapter
from dual_models import MODELS,ENDPOINT,SERVICE,check_files,check_runtime,configuration


def test_existing_model_adapter_accepts_weighted_two_model_config(tmp_path):
    paths={k:tmp_path/v for k,v in MODELS.items()}
    conf=configuration(paths)
    path=tmp_path/"model.json"
    path.write_text(json.dumps(conf))
    digest=hashlib.sha256(path.read_bytes()).hexdigest()
    got,ids=Adapter.load(dict(configuration=str(path),configuration_sha256=digest,id=SERVICE,
                             model="qwen-0.5b",endpoint=ENDPOINT))
    assert set(ids)==set(MODELS) and got["external_scaler_enabled"] is False
    for m in got["args"]["llm_configs"]:
        opts=m["deployment_config"]
        assert opts["num_replicas"]==1 and opts["autoscaling_config"] is None
        assert opts["ray_actor_options"]["resources"]=={"NPU":1}


def test_file_verification_rejects_extra_or_truncated_weights(tmp_path):
    m=tmp_path/"model.safetensors";m.write_bytes(b"unit-only")
    paths={"x":tmp_path}
    expected={"x":{m.name:hashlib.sha256(m.read_bytes()).hexdigest()}}
    assert check_files(paths,expected)["x"]["verified_files"]==1
    (tmp_path/"extra.safetensors").touch()
    with pytest.raises(ValueError,match="extra"):
        check_files(paths,expected)
    (tmp_path/"extra.safetensors").unlink()
    m.write_bytes(b"wrong")
    with pytest.raises(ValueError,match="artifact differs"):
        check_files(paths,expected)


def test_active_controller_and_foreign_model_block_default_release():
    status={"workspace":"admin/myc-ride-prod-260","run_id":"runtime","controllers":[],"model_services":[]}
    check_runtime(status,"runtime")
    for row in (dict(controllers=[{"job_status":"RUNNING"}]),dict(model_services=[{"id":"external"}])):
        with pytest.raises(ValueError):
            check_runtime(dict(status,**row),"runtime")
