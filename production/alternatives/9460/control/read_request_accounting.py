"""Capture public Request state for one exact model and Mod. No mutating requests."""
import json
from pathlib import Path
import sys
import time
import urllib.request

generation,study,job=sys.argv[1:]
base=Path("/workspace/home/ride-production-260")
target=base/"mixed-study"/generation/study
ready=json.loads((target/study/"ready.json").read_bytes())
configured=json.loads((target/"study/operator.json").read_bytes())
assert (ready["private_run"],ready["run"],ready["job"])==(generation,study,job)
row=configured["controller_jobs"]["request"]
url=configured["request_endpoint"]
if url!="http://127.0.0.1:18701":raise ValueError("Unexpected Request endpoint")
client=urllib.request.build_opener(urllib.request.ProxyHandler({}))
def get(path):
    with client.open(url+path,timeout=8) as res:return json.load(res)
identity=get("/identity")
if identity["id"]!=row["id"] or identity["configuration_sha256"]!=row["configuration_sha256"]:
    raise ValueError("Unexpected Request service")
status=get("/status")
print(json.dumps(dict(unix=time.time(),study=study,application=ready["application"],job=job,
          request_job=row["job_id"],request_id=row["id"],
          accounting={name:status[name] for name in ("active_requests","waiting_requests","active_programs","unknown_requests","members","ordinary_request_routing")},
          telemetry=status.get("engine_metrics"))))
