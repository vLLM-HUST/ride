"""Cross-check production wheel exercise and model access log after each fault."""
import json,re,sys
from pathlib import Path
run=Path(__file__).resolve().parent/sys.argv[1]
rows={r["event"]:r["data"] for r in map(json.loads,(run/"effects.jsonl").read_text().splitlines())}
assert json.loads((run/"job.json").read_text())["status"]=="SUCCEEDED"
model=rows["model"]
replica,=model["replicas"]
assert rows["kill"]["job"] != rows["stop"]["job"]
assert rows["kill"]["binding"]==rows["stop"]["binding"]
for action,terminal in [("kill","FAILED"),("stop","STOPPED")]:
    row=rows[action]
    assert rows[action+"-state"]==dict(expected=[replica],observed=[replica],terminal=terminal)
    assert row["replicas"]==[replica] and row["model_job"]=="RUNNING" and row["terminal"]==terminal
    assert row["usage"]["completion_tokens"]>0
access=re.findall(re.escape(model["deployment"])+" "+re.escape(replica)+r" (\S+) -- CALL chat OK",(run/"ray.log").read_text())
assert len(set(access))>=3,access
if "duplicate_rejected" in rows:
    rejected=rows["duplicate_rejected"]
    assert "ActorAlreadyExistsError" in " ".join(rejected["reason"])
    assert rejected["target"]==1 and rejected["surviving_job"]==rows["kill"]["job"]
    assert rejected["job"] not in (rows["kill"]["job"],rows["stop"]["job"])
assert rows["cleanup"]==[]
print(json.dumps(dict(status="PASS",model=model["job"],replica=replica,chat_request_ids=sorted(set(access)),
                      failed_job=rows["kill"]["job"],stopped_job=rows["stop"]["job"]),indent=2))
