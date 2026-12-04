"""Check RIDE, Ray Jobs, plugin action receipts, and post-uninstall state from raw responses."""
import argparse
import hashlib
import json
from pathlib import Path


def audit(folder):
    rows=[json.loads(l) for l in (folder/"events.jsonl").read_text().splitlines()]
    def of(k):return [r for r in rows if r["event"]==k]
    observations=of("observe")
    assert len(observations)==2
    jobs=[r["job"] for r in observations]
    assert len(set(jobs))==2 and jobs==[r["reply"]["job_id"] for r in of("registration")]
    for r in observations:
        assert r["ride"]["job_id"]==r["ray"]["submission_id"]==r["job"]
        assert r["ray"]["status"]=="RUNNING" and r["ride"]["ready"] and r["ride"]["type"]=="readiness-history"
        assert r["sample"]["transitions"]==r["next_sample"]["transitions"]==1
        assert r["next_sample"]["observations"]>r["sample"]["observations"]
    before,after=of("chat"); assert before["job"]==after["job"]
    ack,=of("acknowledge"); assert ack["unauthorized_status"]==403
    assert ack["denied_readback"]["state"]==ack["before"]["state"] and ack["denied_readback"]["resource_version"]==ack["before"]["resource_version"]
    assert ack["before"]["state"]["pending"] and not ack["after"]["state"]["pending"]
    response=ack["receipt"]; action=ack["action"]
    expected_hash=hashlib.sha256(json.dumps(action,sort_keys=True,separators=(",",":")).encode()).hexdigest()
    assert response["request_sha256"]==expected_hash and response["schema"]=="ride.action-result/v1"
    assert ack["after"]["resource_version"]==response["resource_version"]!=ack["before"]["resource_version"]
    recovered,=of("recovered")
    assert ack["replayed"]==recovered["replayed"]==response
    assert recovered["snapshot"]["resource_version"]==ack["after"]["resource_version"]
    assert recovered["snapshot"]["state"]["acknowledged"]==1
    assert [(r["job"],r["status"],r["after"]) for r in of("reject")]==[(j,409,"RUNNING") for j in jobs]
    assert [(r["job"],r["terminal"]) for r in of("stop")]==[(j,"STOPPED") for j in jobs]
    uninstall=json.loads((folder/"uninstall-readback.json").read_text())
    assert uninstall["entry_points"]==[] and uninstall["controller"]["job_status"]=="STOPPED"
    assert uninstall["controller"]["job_id"]==jobs[-1] and not uninstall["controller"]["ready"]
    assert uninstall["model_job"]==after["job"] and uninstall["generation"]["usage"]["completion_tokens"]>0
    return {"model_evidence":uninstall["generation"].get("ride_evidence_type","model API"),
            "ray_jobs":jobs,"resource_status_after_uninstall":uninstall["controller"],
            "operator_actions":1,"denied_action_http":403,"stale_job_stop_http":409,
            "model_job":after["job"],"runtime_run":uninstall["runtime_run_id"],
            "packages":json.loads((folder/"versions.json").read_text())["packages"]}


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("folder",type=Path)
    print(json.dumps(audit(p.parse_args().folder),indent=2))
