import json
from pathlib import Path
import pytest
from lifecycle import artifacts,materialize,steps,verify_live,keep,CONTROL,HERE

def test_distinct_capsules_restore_the_exact_original_bytes(tmp_path):
    _,versions=artifacts()
    for key,source in versions.items():
        materialize(source,tmp_path/key)
    assert (tmp_path/"baseline"/CONTROL/"manage.py").read_bytes()!=(tmp_path/"candidate"/CONTROL/"manage.py").read_bytes()
    assert versions["baseline"]["wheels"]["ride_control_plane-0.3.5rc2-py3-none-any.whl"]==versions["candidate"]["wheels"]["ride_control_plane-0.3.5rc2-py3-none-any.whl"]
    broken={"commit":versions["baseline"]["commit"],"files":{str(CONTROL/"manage.py"):"0"*64}}
    with pytest.raises(ValueError):materialize(broken,tmp_path/"broken")

def test_persistent_redeploy_is_separate_from_removal():
    run=steps("run");stop=steps("stop")
    assert [version for stage,version,phase in run if phase=="live"]==["baseline","candidate","baseline","candidate"]
    assert stop==[("service","candidate",step) for step in ("remove-model","remove-manager","released")]
    assert steps("serve")==[step for step in run if step[0]=="service"]
    assert steps("serve")[0]==("service","candidate","vacant")
    assert run.index(("rollback","baseline","released"))<run.index(("service","candidate","manager"))

def test_refuse_stale_receipt_or_partial_generation(tmp_path):
    path=tmp_path/"receipt.json"
    keep(path,{"job":"a"});keep(path,{"job":"a"})
    with pytest.raises(ValueError):keep(path,{"job":"b"})
    actual=json.loads((HERE.parent/"control/evidence/qualification-acl1-readback.json").read_bytes())
    with pytest.raises(ValueError):verify_live(actual,actual["job"])
    actual["external_scaler_enabled"]=False;actual["available_npu"]=2
    verify_live(actual,actual["job"])
    next(iter(actual["models"].values()))["responses"].pop()
    with pytest.raises(ValueError):verify_live(actual,actual["job"])


def test_final_candidate_reinstalls_verified_wheel_without_changing_baseline(tmp_path):
    from lifecycle import model_flags,read
    _, versions = artifacts("v6")
    source = versions["candidate"]
    candidate = tmp_path/"candidate"
    materialize(source,candidate)
    descriptor = read(candidate/source["request_descriptor"])
    assert read(candidate/CONTROL/"release-request.json") == descriptor
    assert read(candidate/CONTROL/"packages.json")[descriptor["wheel"]] == descriptor["sha256"]
    assert not versions["baseline"].get("request_descriptor")
    seq = steps("run",versions)
    assert [s[0] for s in seq if s[2]=="request-overlay"] == ["upgrade","service"]
    for stage in ("upgrade","service"):
        assert seq.index((stage,"candidate","vacant")) < seq.index((stage,"candidate","request-overlay")) < seq.index((stage,"candidate","manager"))
    assert "--engine-sampler" in model_flags(source,"deploy")
    assert descriptor["sha256"] in model_flags(source,"live")
    assert "--engine-sampler" not in model_flags(source,"defaults")
    actual=read(HERE.parent/"control/evidence/recovered-9460/metrics6cross/operate_dual-status.json")
    verify_live(actual,actual["job"],programmable=True)
    wrong=dict(actual,active_mods=["request"])
    with pytest.raises(ValueError):verify_live(wrong,actual["job"],programmable=True)


def test_team_endpoint_binds_actual_catalog_application_and_port():
    from client import endpoint
    actual=__import__("json").loads((HERE.parent/"control/evidence/recovered-9460/metrics6cross/operate_dual-status.json").read_bytes())
    assert endpoint(actual,19460)=="http://127.0.0.1:19460/"+actual["endpoint"].split("/")[-1]+"/v1"
    with pytest.raises(ValueError):endpoint(dict(actual,application="wrong"),19460)
    with pytest.raises(ValueError):endpoint(dict(actual,endpoint="http://unrelated.invalid:18671/ride-v01-9460-dual"),19460)
