"""Release an independently qualified empty workspace after a complete negative mechanism test."""
import argparse
import json
from pathlib import Path

from bridge import ARTIFACT,BASE,HERE,VARIANT,check,current,get,keep,read,sha
from devices import physical
from p4_accept import audit
from variant import idle


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("expected-run","expected-runtime","attempt","archive-sha256"):p.add_argument("--"+name,required=True)
    args=p.parse_args()
    import re
    check(VARIANT and re.fullmatch("[a-z][a-z0-9-]{0,19}",args.attempt) and re.fullmatch("[a-f0-9]{64}",args.archive_sha256),
          "expected candidate, attempt and original local archive seal required")
    active,token=current(args.expected_run)
    home=ARTIFACT/active["run"];out=home/("p4-"+args.attempt)
    facts=dict(run=active["run"],runtime=args.expected_runtime,variant=VARIANT,attempt=args.attempt)
    check(read(out/"handoff.json")==facts,"original resource holder has not handed over")
    status=get(active["dashboard"]+"/api/jobs/ride-p4-"+active["run"].split("-")[-1]+"-"+args.attempt,token)
    check(status["status"]=="FAILED","only a terminal negative mechanism run is eligible")
    model=read(out/"model-job.json");mod=read(out/"instance-job.json")
    owner=read(out/"owner.json")
    check(owner["candidate_sha256"]==VARIANT and owner["runtime"]==args.expected_runtime and owner["private_run"]==active["run"],
          "scope drift")
    expected=out/"physical-after.json"
    # An infrastructure failure or interrupted setup remains available for direct repair.
    requisite=["workload.json","replica-access.json"]+[f"action-{n}.json" for n in (2,4,1)]+[f"point-{n}.json" for n in range(4)]
    check(all((out/key).is_file() for key in requisite) and expected.is_file(),"mechanism did not collect all raw outcomes")
    try:audit(out)
    except ValueError as err:failure=str(err)
    else:raise ValueError("independent mechanism audit passed; investigate the Job failure")
    idle(active,token,args.expected_runtime)
    for job in (model["job"],mod["job"]):
        check(get(active["dashboard"]+"/api/jobs/"+job,token)["status"] in ("STOPPED","SUCCEEDED","FAILED"),"test job still running")
    import ray
    bound=read(BASE/"p6-study"/active["run"]/"study/binding.json")
    present=physical(ray,read(HERE/"npu-pods.json"),bound["npu_devices"])
    before=read(out/"physical-before.json")
    after=read(expected)
    def identities(devices):return {(r["host"],r["pci"],r["uid"]) for r in devices}
    check(len(identities(present))==4 and identities(present)==identities(before)==identities(after) and
          not any(r["processes"] for r in present+after),"hardware identity drift or occupied device")
    keep(out/"negative-release.json",dict(failure=failure,archive_sha256=args.archive_sha256,job=status["submission_id"],
                                        physical_after_sha256=sha(expected),independent_devices=present))
    keep(home/"handoff.json",{k:v for k,v in facts.items() if k!="attempt"})
    print(json.dumps(dict(released=True,negative=failure,archive_sha256=args.archive_sha256)))


if __name__=="__main__":main()
