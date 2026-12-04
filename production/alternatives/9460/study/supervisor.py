"""Execute the frozen four-device campaign serially after explicit, generation-bound handoff."""
import argparse
import fcntl
import json
import os
import re
import shlex
import subprocess
import sys
import time
from pathlib import Path

from bridge import current as active_generation
from bridge import HERE,STUDY,check,keep,shape_generation,private,read,sha


def parse():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("run","submit","status","handoff","retire-waiting"))
    p.add_argument("--expected-run",required=True)
    p.add_argument("--expected-runtime",required=True)
    p.add_argument("--expected-binding",required=True)
    p.add_argument("--calibration-scope",required=True)
    p.add_argument("--attempt",default="initial")
    p.add_argument("--expected-capsule")
    return p.parse_args()


def write_atomic(path,row):
    staging=path.with_suffix(".new")
    with staging.open("w") as fp:
        json.dump(row,fp,sort_keys=True);fp.flush();os.fsync(fp.fileno())
    os.replace(staging,path)


def invoke(script,*extra,accepted=(0,)):
    command=[sys.executable,"-u",str(HERE/(script+".py")),*extra]
    # No credentials in argv; send bounded diagnostics only on failure.
    p=subprocess.run(command,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    def safe(value):
        token=os.environ.get("RAY_AUTH_TOKEN")
        return value.replace(token,"[REDACTED]") if token else value
    if p.returncode not in accepted:raise RuntimeError(f"{script} {extra[0]} exit={p.returncode}: "+safe(p.stdout[-900:]+p.stderr[-2200:]))
    return p.stdout


def crosses_seed(current, index, jobs):
    if not current or index == 0 or not jobs:
        return False
    return jobs[index-1]["seed"] != jobs[index]["seed"] and current["operation"] != "window-"+str(index)


def main():
    a=parse()
    active,token=active_generation(a.expected_run)
    campaign=private(STUDY/active["run"])
    root=campaign/"study"
    check(sha(root/"binding.json")==a.expected_binding and re.fullmatch("[a-z0-9-]{1,24}",a.attempt),"wrong binding or attempt")
    witness=read(campaign/"generations"/a.calibration_scope/"native-owner.json")
    check(witness["runtime"]==a.expected_runtime,"incorrect Runtime")
    facts=dict(run=a.expected_run,runtime=a.expected_runtime,binding=a.expected_binding,calibration_scope=a.calibration_scope)
    home=private(campaign/"orchestration")
    handoff=home/"handoff.json"
    statefile=home/"checkpoint.json"
    name="ride-p6-matrix-"+active["run"].split("-")[-1]+"-"+a.attempt
    common=["--expected-run",a.expected_run,"--expected-runtime",a.expected_runtime,"--expected-binding",a.expected_binding]
    handoff_lock=None
    if a.action in ("handoff","retire-waiting"):
        handoff_lock=(home/"handoff.lock").open("a")
        fcntl.flock(handoff_lock,fcntl.LOCK_EX)
    if a.action=="handoff":
        keep(handoff,facts)
        print(json.dumps(dict(handed_off=True,**facts)));return
    if a.action in ("submit","status","retire-waiting"):
        from ray.job_submission import JobSubmissionClient
        os.environ.pop("RAY_ADDRESS",None)
        os.environ.pop("RAY_API_SERVER_ADDRESS",None)
        jobs=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
        check(jobs.get_address().rstrip("/")==active["dashboard"],"wrong Jobs endpoint")
        entry=shlex.join([sys.executable,"-u",str(HERE/"supervisor.py"),"run",*common,
                          "--calibration-scope",a.calibration_scope,"--attempt",a.attempt])
        matches=[j for j in jobs.list_jobs() if j.submission_id==name]
        if a.action=="retire-waiting":
            checkpoint=read(statefile)
            check(not handoff.exists() and not checkpoint["owner"] and checkpoint["completed"]==0 and
                  checkpoint["phase"]=="WAITING_FOR_HANDOFF" and checkpoint["job"]==name,"cannot retire an executing study")
            actual,=matches
            argv=shlex.split(actual.entrypoint)
            check(re.fullmatch(r"[a-f0-9]{64}",a.expected_capsule or "") and
                  Path(argv[2])==HERE.parent/a.expected_capsule/"supervisor.py" and
                  argv[:2]==[sys.executable,"-u"] and argv[3:]==shlex.split(entry)[3:],"different waiting Job or source")
            jobs.stop_job(name)
            deadline=time.monotonic()+60
            while not jobs.get_job_status(name).is_terminal():
                check(time.monotonic()<deadline,"waiting job shutdown incomplete")
                time.sleep(1)
        if a.action=="submit":
            if matches:check(matches[0].entrypoint==entry,"different immutable capsule; select another attempt only after the old one ends")
            else:
                competitors=[j for j in jobs.list_jobs() if (j.submission_id or "").startswith("ride-p6-matrix-") and not j.status.is_terminal()]
                check(not competitors,"another matrix job is active")
                jobs.submit_job(submission_id=name,entrypoint=entry,entrypoint_num_cpus=0,entrypoint_resources={"node:__internal_head__":.001})
        print(json.dumps(dict(job=name,status=jobs.get_job_status(name).value,checkpoint=read(statefile) if statefile.exists() else None,
                              handoff=handoff.exists(),capsule=HERE.name)));return
    lock=(home/"supervisor.lock").open("a")
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    state=read(statefile) if statefile.exists() else dict(study=facts,owner=None,phase="WAITING_FOR_HANDOFF",completed=0)
    check(state["study"]==facts,"wrong durable campaign")
    def save(phase,**changes):
        state.update(changes,phase=phase,updated=time.time(),job=name)
        write_atomic(statefile,state)
        print(json.dumps(dict(phase=phase,completed=state["completed"],time=state["updated"])),flush=True)
    jobs_in_order=[]
    def switch(mode,index):
        current=state.get("owner")
        if current and (current["mode"]!=mode or crosses_seed(current,index,jobs_in_order)):
            save("STOPPING_PREVIOUS")
            invoke("shape","stop",*common,"--mode",current["mode"],"--operation",current["operation"],"--calibration-scope",a.calibration_scope)
            save("PREVIOUS_REMOVED",owner=None)
            current=None
        if not current:
            op="window-"+str(index)
            if mode=="native" and index==0:op="calibrated-native"
            identity=shape_generation(active["run"],a.expected_runtime,mode,op)
            current=dict(mode=mode,operation=op,scope=identity)
            save("STARTING_SHAPE",owner=current)
        argv=[*common,"--mode",mode,"--operation",current["operation"],"--calibration-scope",a.calibration_scope]
        invoke("shape","start",*argv)
        end=time.monotonic()+900
        while True:
            try:
                row=json.loads(invoke("shape","status",*argv).splitlines()[-1])
                check(row["scope"]==current["scope"],"different shape owner");break
            except RuntimeError:
                if time.monotonic()>=end:raise
                time.sleep(8)
        return current["scope"]
    try:
        if not handoff.exists():save("WAITING_FOR_HANDOFF")
        while not handoff.exists():time.sleep(5)
        check(read(handoff)==facts,"handoff belongs to a different run")
        if not (root/"frozen.json").exists():
            scope=switch("native",0)
            save("CALIBRATING")
            invoke("formal","calibrate",*common,"--scope",scope)
            save("FREEZING")
            invoke("formal","freeze",*common,"--scope",scope)
        seal=sha(root/"frozen.json")
        if "seal" in state:check(seal==state["seal"],"frozen formal seal changed")
        jobs_in_order=read(root/"frozen.json").get("jobs",[])
        save("FORMAL",seal=seal)
        formal=[*common,"--manifest-sha256",seal]
        while True:
            position=json.loads(invoke("formal","next",*formal).splitlines()[-1])
            item=position["next"]
            if item is None:break
            n=position["completed"]
            scope=switch("native" if item["arm"]=="ray-default" else "capacity",n)
            save("MEASURING",key=item["key"],completed=n)
            invoke("formal","window",*formal,"--scope",scope,"--key",item["key"])
            save("WINDOW_RECORDED",completed=n+1)
        save("AUDITING")
        try:
            invoke("formal","audit",*formal,accepted=(0,3))
            report=read(root/"production-audit.json")
            passed=report["framework_budget_met"] and all(row["passed"] for row in report["scaling"])
        finally:
            current=state["owner"]
            if current:
                invoke("shape","stop",*common,"--mode",current["mode"],"--operation",current["operation"],"--calibration-scope",a.calibration_scope)
                save("FINAL_SHAPE_REMOVED",owner=None)
        save("FINISHED" if passed else "FINISHED_WITH_NEGATIVE_RESULTS",framework_budget_met=report["framework_budget_met"],
             audit_sha256=sha(root/"production-audit.json"))
    except BaseException as exc:
        save("ERROR",error=str(exc)[-3000:],failed_phase=state["phase"])
        raise


if __name__=="__main__":
    os.umask(0o077)
    main()
