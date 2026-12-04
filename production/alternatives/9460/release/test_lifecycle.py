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
    assert stop[:len(run)]==run and [s[2] for s in stop[len(run):]]==["remove-model","remove-manager","released"]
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
