"""Request termination of an exact empty private cluster generation in its dedicated workspace."""
import argparse
import json
from pathlib import Path
import shlex
import time
from urllib.request import ProxyHandler,Request,build_opener
import ray
from ray.job_submission import JobSubmissionClient

p=argparse.ArgumentParser(description=__doc__)
p.add_argument("--expected-run",required=True)
args=p.parse_args()
if ray.__version__!="2.48.0":raise ValueError("Run with the platform Python")
root=Path("/workspace/home/ride-production-260")
record=json.loads((root/"active.json").read_text())
scope=Path(record["scope"])
if scope!=root/"runs"/args.expected_run or record["run"]!=args.expected_run:raise ValueError("Generation differs")
jobs=JobSubmissionClient("http://127.0.0.1:8265")
live=[j for j in jobs.list_jobs() if j.submission_id==record["outer_job"]]
if len(live)!=1 or live[0].status.value!="RUNNING" or live[0].entrypoint!=shlex.join(["python3","-u",str(scope/"driver.py"),args.expected_run]):
    raise ValueError("Outer Job owner or entrypoint differs")
key=(root/"management/ray.token").read_text().strip()
opener=build_opener(ProxyHandler({}))
def get(path):
    req=Request(record["dashboard"]+path,headers={"Authorization":"Bearer "+key})
    with opener.open(req,timeout=5) as r:return json.load(r)
if get("/api/serve/applications/").get("applications"):raise ValueError("Remove owned Serve applications first")
if any(j.get("submission_id") and j["status"] in ("RUNNING","PENDING") for j in get("/api/jobs/")):
    raise ValueError("Drain and stop owned model and Mod Jobs first")
(scope/"stop").touch(exist_ok=True)
deadline=time.monotonic()+120
while time.monotonic()<deadline:
    if jobs.get_job_status(args.expected_run).is_terminal():break
    time.sleep(1)
if jobs.get_job_status(args.expected_run).value!="SUCCEEDED":raise ValueError("Scoped Job did not exit cleanly")
ray.init(address="auto",logging_level="ERROR")
resources=ray.available_resources()
if resources.get("NPU")!=4:raise ValueError("Outer reservation not fully released")
print(json.dumps({"run":args.expected_run,"outer_ray_npu":resources["NPU"],"job":"SUCCEEDED"}))
