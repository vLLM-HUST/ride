"""CPU checks of the four-pod preflight receipt and private capability binding."""
from pathlib import Path
import json
import tempfile

import pytest
from mixed_bridge import SERVICE,capability,confirm_artifacts,owned_service


def test_immutable_revision_requires_unique_owned_job():
    row={"job_id":"job-1","id":SERVICE+"-acl1"}
    assert owned_service([row],"job-1")==row["id"]
    for rows in ([],[row,row],[dict(row,id=SERVICE+"/other")],[dict(row,job_id="other")]):
        with pytest.raises(ValueError):owned_service(rows,"job-1")


def test_four_independent_artifact_receipts():
    lock=json.loads((Path(__file__).resolve().parents[1]/"control/dual-artifacts.json").read_text())
    topology={f"10.0.0.{i}":{"pod":f"pod{i}"} for i in range(4)}
    sources={model:"/shared/"+model for model in lock}
    files=[{"pod":node["pod"],"models":{model:{"path":sources[model],"verified_files":len(locked),
            "weights":sorted(n for n in locked if n.endswith(".safetensors")),
            "files":{n:{"sha256":sha} for n,sha in locked.items()}} for model,locked in lock.items()}} for node in topology.values()]
    confirm_artifacts(files,topology,sources,lock)
    with pytest.raises(ValueError,match="four deployment"):confirm_artifacts(files[:3],topology,sources,lock)
    files[2]["models"]["qwen-7b"]["files"]["tokenizer.json"]["sha256"]="0"*64
    with pytest.raises(ValueError,match="incomplete model"):confirm_artifacts(files,topology,sources,lock)


def test_credential_must_refer_to_original_inode():
    with tempfile.TemporaryDirectory() as path:
        root=Path(path)
        source=root/"original";source.touch(mode=0o600);dest=root/"bound"
        capability(source,dest);capability(source,dest)
        dest.unlink();dest.touch(mode=0o600)
        with pytest.raises(ValueError,match="differs"):capability(source,dest)
        source.chmod(0o644)
        with pytest.raises(ValueError,match="invalid"):capability(source,dest)


def test_required_metrics_binding_rejects_the_old_uninstrumented_traffic_model():
    from mixed_bridge import request_binding
    cfg={"args":{"llm_configs":[{"model_loading_config":{"model_id":"qwen-7b"},"log_engine_metrics":False}]}}
    assert request_binding(cfg,{},"app",{})=={}
    with pytest.raises(ValueError,match="requires the traffic engine exporter"):
        request_binding(cfg,{},"app",{},True)
