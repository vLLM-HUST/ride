"""Submit a bounded named qualification action to the current authenticated private Ray head."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import sys
import time

from bridge import BASE,HERE,check,current

p=argparse.ArgumentParser()
p.add_argument("action",choices=("bind","verify","calibrate","freeze"))
p.add_argument("--expected-run",required=True)
p.add_argument("--operation",required=True)
p.add_argument("--expected-binding")
a=p.parse_args()
check(re.fullmatch(r"[a-z0-9][a-z0-9-]{0,40}",a.operation),"invalid operation ID")
active,token=current(a.expected_run)
from ray.job_submission import JobSubmissionClient
# Set only the target private Dashboard, before creating the active client.
os.environ.pop("RAY_ADDRESS",None)
os.environ.pop("RAY_API_SERVER_ADDRESS",None)
client=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
check(client.get_address().rstrip("/")==active["dashboard"],"wrong private Jobs endpoint")
argv=[str(BASE/"venv/bin/python"),"-u",str(HERE/"bridge.py"),a.action,"--expected-run",active["run"]]
if a.expected_binding:argv+=["--expected-binding",a.expected_binding]
entry=shlex.join(argv)
name="ride-p6-"+active["run"].split("-")[-1]+"-"+a.operation
def find():return next((j for j in client.list_jobs() if j.submission_id==name),None)
job=find()
if not job:
    client.submit_job(submission_id=name,entrypoint=entry,entrypoint_num_cpus=0,entrypoint_resources={"node:__internal_head__":.001})
job=find()
check(job and job.entrypoint==entry,"a different immutable operation owns that ID")
while not client.get_job_status(name).is_terminal():time.sleep(2)
text=client.get_job_logs(name).replace(token,"[REDACTED]")
if client.get_job_status(name).value!="SUCCEEDED":raise RuntimeError(f"{name} failed: "+text[-4500:])
results=[json.loads(l[len("RIDE_STUDY "):]) for l in text.splitlines() if l.startswith("RIDE_STUDY ")]
check(len(results)==1,"missing unambiguous qualification receipt")
print(json.dumps(dict(job=name,status="SUCCEEDED",capsule=HERE.name,result=results[0]),indent=2))
