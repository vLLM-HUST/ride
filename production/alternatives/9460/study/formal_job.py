"""Bind scoped workload invocations to immutable Ray Job receipts, including client reconnections."""
import hashlib
import json
import os
from pathlib import Path
import shlex
import sys
import time
from bridge import BASE,HERE,check,current


def main(argv):
    # The invoked formal program parses and independently verifies all workload arguments and seals.
    expected=argv[argv.index("--expected-run")+1]
    active,token=current(expected)
    os.environ.pop("RAY_ADDRESS",None)
    os.environ.pop("RAY_API_SERVER_ADDRESS",None)
    from ray.job_submission import JobSubmissionClient
    jobs=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
    check(jobs.get_address().rstrip("/")==active["dashboard"],"wrong qualification dashboard")
    command=shlex.join([str(BASE/"venv/bin/python"),"-u",str(HERE/"formal.py"),*argv])
    batch=hashlib.sha256(command.encode()).hexdigest()[:20]
    name="ride-p6-"+active["run"].split("-")[-1]+"-"+batch
    if argv[0]=="next":
        # A cursor read is short and must observe the current journal on every call.
        import subprocess
        subprocess.run(shlex.split(command),check=True)
        return
    matches=[j for j in jobs.list_jobs() if j.submission_id==name]
    if matches:check(len(matches)==1 and matches[0].entrypoint==command,"different qualification Job")
    else:jobs.submit_job(submission_id=name,entrypoint=command,entrypoint_num_cpus=0,
                         entrypoint_resources={"node:__internal_head__":.001})
    while not jobs.get_job_status(name).is_terminal():time.sleep(2)
    log=jobs.get_job_logs(name).replace(token,"[REDACTED]")
    check(jobs.get_job_status(name).value=="SUCCEEDED",name+": "+log[-2500:])
    print(json.dumps(dict(job=name,status="SUCCEEDED",result=log.splitlines()[-1])))


if __name__=="__main__":main(sys.argv[1:])
