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
    for row in (dict(controllers=[{"job_status":"RUNNING"}]),dict(model_services=[{"id":"external","job_status":"RUNNING"}])):
        with pytest.raises(ValueError):
            check_runtime(dict(status,**row),"runtime")

def test_three_mod_profile_only_small_model_has_guard_and_scoped_key(tmp_path):
    from dual_models import target, kv_key
    key=tmp_path/"private-kv"
    kv_key(key)
    assert key.stat().st_mode & 0o077 == 0 and len(key.read_bytes())>=32
    paths={k:tmp_path/v for k,v in MODELS.items()}
    cfg=configuration(paths,"three-mod",key)
    normal=configuration(paths)
    entries={e["model_loading_config"]["model_id"]:e for e in cfg["args"]["llm_configs"]}
    assert cfg["external_scaler_enabled"] and not normal["external_scaler_enabled"]
    assert cfg["id"]==target("three-mod")[0] and normal["id"]!=cfg["id"]
    assert all(e["deployment_config"]["autoscaling_config"] is None for e in entries.values())
    assert entries["qwen-0.5b"]["server_cls"]=="ride_serve_kv.guarded_server.LLMServer"
    assert entries["qwen-0.5b"]["log_engine_metrics"] is False
    assert entries["qwen-0.5b"]["engine_kwargs"]["disable_log_stats"] is False
    assert entries["qwen-0.5b"]["runtime_env"]["env_vars"]["RIDE_KV_RESET_TOKEN_FILE"]==str(key)
    assert str(key) not in json.dumps(entries["qwen-7b"])
    assert str(key) not in json.dumps(cfg["args"]["ingress_deployment_config"])
    assert key.read_text() not in json.dumps(cfg)
    path=tmp_path/"qual.json";path.write_text(json.dumps(cfg))
    assert Adapter.load(dict(configuration=str(path),configuration_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                             id=cfg["id"],endpoint=cfg["endpoint"],model="qwen-7b"))[1]==list(MODELS)


def test_redeployment_keeps_first_owner_and_rejects_unowned_predecessor(tmp_path):
    from dual_models import deployment_attempt, seal
    assert deployment_attempt(tmp_path, "first", None) == tmp_path
    seal(tmp_path/"owner.json", {"job":"model-a"})
    p=deployment_attempt(tmp_path,"r2","model-a")
    assert p==tmp_path/"attempts"/"r2"
    assert deployment_attempt(tmp_path,"r2","model-a")==p
    with pytest.raises(ValueError):
        deployment_attempt(tmp_path,"r3","foreign")
    with pytest.raises(ValueError):
        deployment_attempt(tmp_path,"../../foreign","model-a")


def test_management_retirement_requires_exact_terminal_job_and_no_serve_route(tmp_path):
    from retire_control import reconciled
    service="ride-v01-9460-dual-qualification"
    p=tmp_path/service;p.mkdir()
    (p/"owner.json").write_text(json.dumps(dict(job="registered",runtime="runtime")))
    row=dict(id=service,job_id="registered",job_status="STOPPED")
    state=dict(model_services=[row],controllers=[],run_id="runtime")
    assert reconciled(tmp_path,state,lambda _: "STOPPED",{})[0]["job"]=="registered"
    with pytest.raises(ValueError):
        reconciled(tmp_path,state,lambda _: "RUNNING",{})
    with pytest.raises(ValueError):
        reconciled(tmp_path,state,lambda _: "STOPPED",{service+"-0a":{"route_prefix":"/"+service}})
    with pytest.raises(ValueError):
        reconciled(tmp_path,dict(state,model_services=[dict(row,job_id="foreign")]),lambda _: "STOPPED",{})


def test_preserve_platform_pythonpath_and_immutable_application_revision(monkeypatch):
    from dual_models import runtime_pythonpath, target
    path="/usr/local/Ascend/ascend-toolkit/latest/python/site-packages"
    monkeypatch.setenv("PYTHONPATH","/tmp/other:"+path+":"+path+":.:")
    assert runtime_pythonpath().split(":")==["/workspace/home/ride-production-260/source","/vllm-workspace/vllm",path]
    assert target("three-mod","acl1")[0].endswith("-qualification-acl1")
    with pytest.raises(ValueError):target("three-mod","../")


def test_reconcile_external_sdk_retirement_is_bound_to_recorded_terminal_job(tmp_path):
    from retire_control import reconciled
    scope=tmp_path/"control-state"/"run"/"mgr"
    work=scope/"p8"/"round1";work.mkdir(parents=True)
    (work/"spec.json").write_text(json.dumps({"id":"review-demo"}))
    (work/"events.jsonl").write_text(json.dumps({"event":"stop","job":"sdk-job","terminal":"STOPPED"})+"\n")
    row=dict(id="review-demo",job_id="sdk-job",job_status="STOPPED")
    status=dict(run_id="runtime",workspace="admin/demo",model_services=[],controllers=[row])
    assert reconciled(scope,status,lambda _: "STOPPED",{})[0]["job"]=="sdk-job"
    with pytest.raises(ValueError):
        reconciled(scope,dict(status,controllers=[dict(row,id="foreign")]),lambda _: "STOPPED",{})


def test_request_metrics_emit_only_for_separately_bound_traffic_model(tmp_path):
    paths={k:tmp_path/v for k,v in MODELS.items()}
    cfg=configuration(paths,"three-mod",tmp_path/"kv.token","metrics2",True)
    small,large=cfg["args"]["llm_configs"]
    assert small["log_engine_metrics"] is False
    assert small["engine_kwargs"]["enable_log_requests"] is True
    assert large["log_engine_metrics"] is True
    assert all(m["engine_kwargs"]["disable_log_stats"] is False for m in (small,large))
    for profile,revision in (("three-mod",None),("dual","metrics2")):
        with pytest.raises(ValueError):configuration(paths,profile,tmp_path/"kv.token",revision,True)


def test_geometry_observer_is_scoped_to_instrumented_traffic_replica(tmp_path):
    from dual_models import GEOMETRY_OVERLAY
    paths={k:tmp_path/v for k,v in MODELS.items()}
    directory=tmp_path/"engine-geometry"
    cfg=configuration(paths,"three-mod",tmp_path/"kv.token","metrics3",True,directory)
    small,traffic=cfg["args"]["llm_configs"]
    assert traffic["server_cls"]=="thunderagent_controller_mod.ride_managed.geometry_server.LLMServer"
    env=traffic["runtime_env"]["env_vars"]
    assert env["RIDE_KV_GEOMETRY_DIR"]==str(directory) and env["PYTHONPATH"].split(":")[0]==str(GEOMETRY_OVERLAY)
    assert "RIDE_KV_GEOMETRY_DIR" not in small["runtime_env"]["env_vars"]


def test_study_handoff_must_bind_four_empty_devices_and_exact_candidate(tmp_path):
    from retire_control import study_receipts
    scope=tmp_path/"control-state"/"generation"/"manager";scope.mkdir(parents=True)
    digest="a"*64
    p4=tmp_path/"p6-candidates"/digest/"generation"/"p4-actual";p4.mkdir(parents=True)
    def save(name,value):
        (p4/name).write_text(json.dumps(value))
    run={"run_id":"runtime","workspace":"owner"}
    save("owner.json",dict(private_run="generation",runtime="runtime",workspace="owner",candidate_sha256=digest))
    save("model.json",{"id":"model"});save("model-job.json",{"service":"model","job":"job"})
    save("instance-job.json",{"id":"model-instance","job":"modjob"})
    rows=[dict(host="host",pci=str(i),processes=[]) for i in range(4)]
    save("physical-after.json",rows)
    assert study_receipts(scope,run)=={"controllers":{("model-instance","modjob")},"model_services":{("model","job")}}
    rows[0]["processes"]=[123];save("physical-after.json",rows)
    assert not study_receipts(scope,run)["model_services"]
    rows[0]["processes"]=[];save("physical-after.json",rows)
    assert not study_receipts(scope,dict(run,run_id="foreign"))["controllers"]
