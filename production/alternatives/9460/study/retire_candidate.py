"""Retire an unstarted candidate's two exact waiting Jobs and preserve their immutable provenance."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import sys
import time
from bridge import ARTIFACT,BASE,HERE,VARIANT,check,current,keep,read,sha


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("expected-run","expected-runtime","p4-attempt","p4-capsule","p6-capsule"):p.add_argument("--"+name,required=True)
    p.add_argument("--stock-capsule")
    a=p.parse_args()
    check(VARIANT and re.fullmatch("[a-z][a-z0-9-]{0,19}",a.p4_attempt) and
          all(re.fullmatch("[0-9a-f]{64}",d) for d in (a.p4_capsule,a.p6_capsule)),"candidate provenance required")
    active,token=current(a.expected_run)
    from shape import manager
    _,state,_=manager(active,token)
    check(state["run_id"]==a.expected_runtime,"different Runtime")
    from ray.job_submission import JobSubmissionClient
    os.environ.pop("RAY_ADDRESS",None)
    api=JobSubmissionClient(active["dashboard"],headers={"Authorization":"Bearer "+token})
    home=ARTIFACT/a.expected_run
    scope=home/("p4-"+a.p4_attempt)
    final=home/"retired.json"
    def untouched():
        return not any(p.exists() for p in (home/"handoff.json",home/"binding-receipt.json",scope/"handoff.json",
                    scope/"physical-before.json",ARTIFACT/"native"/("owner-"+active["run"]+".json"),
                    ARTIFACT/"p6-study"/active["run"]/"study/binding.json"))
    def stock_untouched():
        stock=home/"stock-controls"
        return not any(stock.glob("stock-proxy-*")) and not (stock/"completed.json").exists()
    with (home/"candidate-control.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        check(untouched(),"refuse to retire a released or active candidate")
        short=a.expected_run.split("-")[-1]
        children=[("ride-p4-"+short+"-"+a.p4_attempt,a.p4_capsule,"p4.py",["--attempt",a.p4_attempt]),
                  ("ride-p6-bootstrap-"+short+"-"+VARIANT[:12],a.p6_capsule,"variant.py",[])]
        if a.stock_capsule:
            check(re.fullmatch("[0-9a-f]{64}",a.stock_capsule) and stock_untouched(),"stock profile is active or capsule is invalid")
            children.append(("ride-stock-controls-"+short+"-"+VARIANT[:12],a.stock_capsule,"shadow.py",[]))
        receipts=[]
        for name,capsule,script,extra in children:
            j=api.get_job_info(name)
            source=BASE/"p6-capsules"/capsule/script
            argv=shlex.split(j.entrypoint)
            check(sha(source.parent/"p6-candidate.json")==VARIANT and argv==[sys.executable,"-u",str(source),"run",
                  "--expected-run",a.expected_run,"--expected-runtime",a.expected_runtime,*extra],"refuse a different Job")
            check(j.status.value in ("RUNNING","PENDING","STOPPED"),"worker terminated unexpectedly before retirement")
            receipts.append(dict(job=name,capsule=capsule,status=j.status.value))
        keep(home/"retirement-intent.json",dict(run=a.expected_run,runtime=a.expected_runtime,variant=VARIANT,
                                               jobs=[r["job"] for r in receipts]))
        if final.exists():print(json.dumps(read(final)));return
        for row in receipts:
            check(untouched() and stock_untouched(),"handoff appeared during retirement")
            if row["status"]!="STOPPED":api.stop_job(row["job"])
            end=time.monotonic()+90
            while not api.get_job_status(row["job"]).is_terminal():
                check(time.monotonic()<end,"waiting Job stop did not converge")
                time.sleep(.5)
            row["terminal"]=api.get_job_status(row["job"]).value
            check(row["terminal"]=="STOPPED","unexpected terminal result")
        check(untouched() and stock_untouched(),"candidate ran before retirement")
        keep(final,dict(run=a.expected_run,runtime=a.expected_runtime,variant=VARIANT,handoff=False,calibration=False,
                        formal_windows=0,observed=time.time(),jobs=receipts))
        print(json.dumps(read(final)))


if __name__=="__main__":main()
