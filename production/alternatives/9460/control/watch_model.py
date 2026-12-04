"""Collect independent private dashboard events for one RIDE model Job."""
import json
from pathlib import Path
import sys
import time
import urllib.request

job, generation = sys.argv[1:]
base = Path("/workspace/home/ride-production-260")
state=json.loads((base/"active.json").read_bytes())
if state["run"]!=generation or state["dashboard"]!="http://127.0.0.1:18675":
    raise ValueError("Private generation differs")
token=Path(state["token_file"]).read_text().strip()
http=urllib.request.build_opener(urllib.request.ProxyHandler({}))

def get(path):
    request=urllib.request.Request(state["dashboard"]+path,headers={"Authorization":"Bearer "+token})
    with http.open(request,timeout=8) as response:
        return json.load(response)

def snapshot():
    row=get("/api/jobs/"+job)
    if row["submission_id"]!=job:raise ValueError("Job ID drift")
    apps=get("/api/serve/applications/")["applications"]
    name="ride-v01-9460-dual-qualification-"+str(row.get("job_id"))
    app=apps.get(name,{})
    return dict(unix=time.time(),job=job,ray_job=row.get("job_id"),status=row["status"],app=name,
                application_status=app.get("status"),preserved_smoke=apps.get("myc-ride-9460-qwen",{}).get("status"),
                deployments={n:dict(status=d["status"],replicas=[{k:r.get(k) for k in ("replica_id","actor_id","node_id","state")}
                    for r in d["replicas"]]) for n,d in app.get("deployments",{}).items()})

deadline=time.monotonic()+1200
while time.monotonic()<deadline:
    event=snapshot()
    print(json.dumps(event),flush=True)
    if event["status"] in ("FAILED","STOPPED","SUCCEEDED") or event["application_status"]=="DEPLOY_FAILED":
        raise SystemExit(1)
    if event["application_status"]=="RUNNING":break
    time.sleep(6)
else:
    raise TimeoutError("Serve readiness operational deadline exceeded")
