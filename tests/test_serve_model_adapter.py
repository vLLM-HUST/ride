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
    assert shlex.split(Adapter.command(spec)) == ["python3","-m","ride.serve_model",spec["configuration"],spec["configuration_sha256"]]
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


@pytest.mark.parametrize("empty,message,allowed", [
    (True,b"Route table is not populated yet.",True),
    (False,b"Route table is not populated yet.",False),
    (True,b"This proxy is draining.",False),
])
def test_bootstrap_proxy_response(empty,message,allowed):
    from io import BytesIO
    from urllib.error import HTTPError
    from ride.serve_model import proxy_routes
    error=HTTPError("http://head/-/routes",503,"not ready",{},BytesIO(message))
    with patch("ride.serve_model.urlopen",side_effect=error):
        if allowed:
            assert proxy_routes("http://head",empty=empty)=={}
        else:
            with pytest.raises(HTTPError):
                proxy_routes("http://head",empty=empty)


def test_installed_application_provider_catalog(tmp_path):
    from pathlib import Path
    from ride.serve_model import configuration

    spec = sample(tmp_path)
    path = Path(spec["configuration"])
    cfg = json.loads(path.read_bytes())
    cfg.pop("args")
    cfg.update(application_provider={"provider": "external", "options": {}}, model_ids=["qwen-7b"])

    def load():
        raw = json.dumps(cfg).encode()
        path.write_bytes(raw)
        return configuration(path, hashlib.sha256(raw).hexdigest())

    assert load() == (cfg, ["qwen-7b"])
    for invalid in ([], [None], ["qwen-7b", "qwen-7b"], {"qwen-7b": True}):
        cfg["model_ids"] = invalid
        with pytest.raises(ValueError):
            load()
    cfg.update(args={}, model_ids=["qwen-7b"])
    with pytest.raises(ValueError, match="builder"):
        load()


def test_external_writer_requires_fixed_ingress_and_models(tmp_path):
    from pathlib import Path
    from ride.serve_model import configuration
    path=Path(sample(tmp_path)["configuration"])
    cfg=json.loads(path.read_bytes())
    cfg["external_scaler_enabled"]=True
    def load():
        raw=json.dumps(cfg).encode()
        path.write_bytes(raw)
        return configuration(path,hashlib.sha256(raw).hexdigest())
    with pytest.raises(ValueError,match="fixed initial capacity"):
        load()
    cfg["args"]["ingress_deployment_config"]={"num_replicas":1}
    for model in cfg["args"]["llm_configs"]:
        model["deployment_config"]={"num_replicas":1}
    assert load()[0]["external_scaler_enabled"]
    cfg["autoscaling_policy"]={"policy_function":"module.scale"}
    with pytest.raises(ValueError,match="conflicts"):
        load()


def test_runtime_readiness_waits_for_engine_before_catalog(tmp_path):
    spec=sample(tmp_path)
    app={"route_prefix":"/"+spec["id"],"status":"RUNNING","deployments":{
        "OpenAiIngress":{"status":"HEALTHY","replicas":[{"state":"RUNNING"}]},
        "LLMServer:qwen":{"status":"UPDATING","replicas":[{"state":"STARTING"}]}}}
    with patch("ride.sdk.PeerClient") as peer, patch.object(Adapter,"probe") as catalog:
        peer.return_value.get.return_value={"applications":{spec["id"]+"-01000000":app}}
        assert Adapter.probe_runtime(spec,"http://head:8265")=={"model_ready":False}
        catalog.assert_not_called()
        app["deployments"]["LLMServer:qwen"]={"status":"HEALTHY","replicas":[{"state":"RUNNING"}]}
        Adapter.probe_runtime(spec,"http://head:8265")
        catalog.assert_called_once_with(spec)
