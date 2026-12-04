"""Replace the exact orchestrator between sealed seeds without interrupting an arriving request."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import time

from bridge import BASE,HERE,STUDY,check,current,keep,read,sha


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for k in ("expected-run","expected-runtime","expected-binding","manifest-sha256",
              "previous-job","previous-capsule","calibration-scope","attempt"):
        p.add_argument("--"+k,required=True)
    p.add_argument("--pause-before-key")
    a=p.parse_args()
    active,token=current(a.expected_run)
    campaign=STUDY/a.expected_run; root=campaign/"study"; home=campaign/"orchestration"
    check(re.fullmatch("[a-f0-9]{64}",a.previous_capsule) and re.fullmatch("[a-z0-9-]{1,24}",a.attempt),
          "invalid exact coordinator binding")
    check(sha(root/"frozen.json")==a.manifest_sha256 and sha(root/"binding.json")==a.expected_binding,
          "different campaign")
    sys.path.insert(0,str(HERE/"production/serving"))
    from campaign import validate_manifest
    jobs=validate_manifest(read(root/"frozen.json"))["jobs"]
    if a.pause_before_key:
        index,=[i for i,j in enumerate(jobs) if j["key"]==a.pause_before_key]
        check(index>0 and jobs[index]["arm"]=="ride-request" and jobs[index-1]["arm"]!="ride-request",
              "pause only before the next affected Request window")
        idx=index
        label="request-identity-pause-"+str(idx)
    else:
        idx=next(i for i in range(1,len(jobs)) if jobs[i-1]["seed"]!=jobs[i]["seed"])
        check(idx==108 and jobs[idx-1]["arm"]=="ride-request" and jobs[idx]["arm"]=="ride-off","unexpected seed boundary")
        label="seed1"
    statepath=home/"checkpoint.json"
    journal=campaign/"9460-formal.json"
    expected=[r["key"] for r in jobs[:idx]]
    os.environ.pop("RAY_ADDRESS",None)
    from ray.job_submission import JobSubmissionClient
    api=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
    def old():
        j=api.get_job_info(a.previous_job)
        argv=shlex.split(j.entrypoint)
        check(j.submission_id==a.previous_job and Path(argv[2])==BASE/"p6-capsules"/a.previous_capsule/"supervisor.py" and
              argv[3]=="run" and "--expected-runtime" in argv and argv[argv.index("--expected-runtime")+1]==a.expected_runtime and
              argv[argv.index("--expected-binding")+1]==a.expected_binding,"coordinator identity has changed")
        return j
    while True:
        cp=read(statepath);done=read(journal)["completed"]
        check(cp["job"]==a.previous_job and cp["study"]["runtime"]==a.expected_runtime and
              done==expected[:len(done)] and not old().status.is_terminal(),"another owner, a missed boundary, or a terminal previous Job")
        if cp["phase"]=="MEASURING" and cp["key"]==expected[-1] and (root/expected[-1]/"before.json").is_file():
            break
        time.sleep(5)
    with (campaign/"operation.lock").open("a") as lock:
        # formal.py owns this lock throughout all requests, replica-log joins, Mod
        # cleanup and journal persistence. Waiting here never kills a live window.
        fcntl.flock(lock,fcntl.LOCK_EX)
        cp=read(statepath)
        check(read(journal)==dict(seal=a.manifest_sha256,completed=expected) and
              not (root/jobs[idx]["key"]).exists() and not (root/("setup-"+jobs[idx]["key"])).exists(),
              "previous seed is not sealed or the next window has started")
        prev=old()
        check(cp["job"]==a.previous_job and cp["owner"]["mode"]=="capacity","old coordinator changed")
        keep(home/(label+"-before-coordinator-handoff.json"),dict(checkpoint=cp,old_job=prev.submission_id,
             old_capsule=a.previous_capsule,seal=a.manifest_sha256,binding=a.expected_binding,
             completed=idx,last=expected[-1],next=jobs[idx]["key"],last_raw=sha(root/expected[-1]/"requests.jsonl")))
        if not prev.status.is_terminal():api.stop_job(a.previous_job)
        until=time.monotonic()+90
        while not old().status.is_terminal():
            check(time.monotonic()<until,"old coordinator remains active");time.sleep(.5)
    check(read(journal)["completed"]==expected,"Journal changed during ownership transfer")
    if a.pause_before_key:
        print(json.dumps(dict(paused=True,previous=a.previous_job,last_completed=expected[-1],
             next_unstarted=jobs[idx]["key"],completed=idx,manifest=a.manifest_sha256,terminal=old().status.value)))
        return
    result=subprocess.check_output([sys.executable,str(HERE/"supervisor.py"),"submit",
        "--expected-run",a.expected_run,"--expected-runtime",a.expected_runtime,"--expected-binding",a.expected_binding,
        "--calibration-scope",a.calibration_scope,"--attempt",a.attempt])
    receipt=json.loads(result)
    keep(home/"seed1-new-coordinator.json",receipt)
    print(json.dumps(dict(previous=a.previous_job,completed=idx,seal=a.manifest_sha256,new=receipt["job"],capsule=HERE.name)))


if __name__=="__main__":
    os.umask(0o077)
    main()
