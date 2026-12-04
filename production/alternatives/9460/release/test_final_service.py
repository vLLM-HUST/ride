from pathlib import Path
import json
import pytest

from final_service import HANDOFF,P2,STUDY,RUN,RUNTIME,MANAGER,SEAL,handoff,read,sha


def test_absent_handoff_refused_before_any_cluster_access(tmp_path):
    with pytest.raises(ValueError,match="handoff SHA"):
        handoff(tmp_path/"missing.json","a"*64,tmp_path/"no-freeze",{},{})
    assert not list(tmp_path.iterdir())


def test_old_eager_handoff_or_wrong_digest_rejected():
    eager=STUDY.parent/"metrics6-unbracketed-release.json"
    with pytest.raises(ValueError):
        handoff(eager,"0"*64,STUDY/"frozen.json",{},{})
    with pytest.raises((ValueError,KeyError)):
        handoff(eager,sha(eager),STUDY/"frozen.json",{},{})


def test_incomplete_campaign_demands_recorded_reason_and_rejects_occupied_slot(tmp_path):
    raw=tmp_path/"post-campaign-state.json"
    earlier=read(P2/"devices-after-release.json")
    runtime=read(STUDY/"runtime.json")
    fixture=dict(schema="ride.9460.graph-handoff/v1",generation=RUN,runtime=RUNTIME,management_job=MANAGER,seal=SEAL,
        primary=dict(job="example-primary",status="SUCCEEDED",gate="PASS",completed=324),
        stock=dict(job="example-stock",status="FAILED",gate="FAIL",completed=1),evidence={},
        available_npu=4,applications={},active_mod_jobs=[],active_model_jobs=[],submitted_jobs=[MANAGER],
        devices=[dict(host=d["host"],pci=d["pci"],uid=d["pod_uid"],processes=[]) for d in earlier["devices"]])
    f=tmp_path/"final-handoff.json"
    def verify():
        raw.write_text(json.dumps({k:v for k,v in fixture.items() if k!="evidence"}))
        fixture["evidence"]={raw.name:sha(raw)}
        f.write_text(json.dumps(fixture))
        return handoff(f,sha(f),STUDY/"frozen.json",earlier,runtime)
    with pytest.raises(ValueError,match="blocker"):
        verify()
    fixture["stock"]["blocking_reason"]="recorded terminal error"
    assert verify()["stock"]["completed"]==1
    fixture["devices"][0]["processes"]=[87]
    with pytest.raises(ValueError,match="occupied"):
        verify()
