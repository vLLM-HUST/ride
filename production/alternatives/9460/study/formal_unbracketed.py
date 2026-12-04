"""Hand a measured-but-unbracketed primary matrix to its independent stock controls."""
import argparse
import fcntl
import json
import os
import sys
import time

from bridge import ARTIFACT, STUDY, TOOLS, VARIANT, check, current, get, keep, read, sha
from supervisor import write_atomic
from variant import idle


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--expected-run",required=True)
    p.add_argument("--expected-runtime",required=True)
    p.add_argument("--expected-binding",required=True)
    p.add_argument("--manifest-sha256",required=True)
    a=p.parse_args()
    active,token=current(a.expected_run)
    campaign=STUDY/a.expected_run
    root=campaign/"study"
    orchestration=campaign/"orchestration"
    with (orchestration/"supervisor.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        cp=read(orchestration/"checkpoint.json")
        check(cp["phase"]=="ERROR" and cp["owner"] is None and cp["completed"]==324 and
              cp["study"]["runtime"]==a.expected_runtime and cp["study"]["run"]==a.expected_run and
              cp["study"]["binding"]==a.expected_binding==sha(root/"binding.json") and
              cp["seal"]==a.manifest_sha256==sha(root/"frozen.json"),"not a completed independent formal series")
        job=get(active["dashboard"]+"/api/jobs/"+cp["job"],token)
        check(job["status"]=="FAILED" and "capacity unbracketed" in cp["error"],"no terminal original capacity bracket failure")
        idle(active,token,a.expected_runtime)
        from devices import physical
        from bridge import HERE
        import ray
        hardware=physical(ray,read(HERE/"npu-pods.json"),read(root/"binding.json")["npu_devices"])
        check(len(hardware)==4 and all(not d["processes"] for d in hardware),"driver still owns resources")
        sys.path.insert(0,str(TOOLS))
        from audit import audit,batch
        from campaign import validate_manifest
        from measure import F,freeze
        manifest=validate_manifest(read(root/"frozen.json"))
        check(freeze(root)==manifest,"changed frozen plan")
        journal=read(campaign/"9460-formal.json")
        check(journal["seal"]==cp["seal"] and journal["completed"]==[j["key"] for j in manifest["jobs"]],
              "incomplete, repeated or reordered primary measurement")
        try:
            audit(root,cp["seal"])
        except ValueError as exc:
            check(str(exc).startswith("capacity unbracketed: "),"other original audit error")
            reason=str(exc)
        else:
            raise ValueError("original audit no longer reports an unbracketed series")
        batches=[batch(root,item) for item in manifest["jobs"]]
        check(all(x["start"]+x["arrival_seconds"]+x["drain_seconds"]<=y["start"]+2 for x,y in zip(batches,batches[1:])),
              "overlapping or reordered formal windows")
        series=[]
        for arm in F["arms"]:
            for seed in F["seeds"]:
                for replicas in F["replicas"]:
                    points=[v for v in batches if (v["arm"],v["seed"],v["replicas"])==(arm,seed,replicas)]
                    check(len(points)==len(F["rate_grid_multipliers"]) and len({v["endpoint"] for v in points})==1,
                          "different workload or ingress on a capacity ladder")
                    unsupported=not points[0]["sustainable"] or all(v["sustainable"] for v in points)
                    series.append(dict(arm=arm,replicas=replicas,seed=seed,bracketed=not unsupported,
                        sustainable=[v["rate"] for v in points if v["sustainable"]]))
        check(any(not s["bracketed"] for s in series),"no unbracketed per-seed series")
        report=root/"unbracketed-primary.json"
        keep(report,dict(original_error=reason,framework_budget_met=None,performance_acceptance="FAIL",
             run=a.expected_run,runtime=a.expected_runtime,seal=cp["seal"],binding=a.expected_binding,
             variant=VARIANT,completed=324,physical_after=hardware,batches=batches,series=series))
        keep(orchestration/"original-unbracketed-checkpoint.json",cp)
        write_atomic(orchestration/"checkpoint.json",dict(cp,phase="FINISHED_WITH_NEGATIVE_RESULTS",
            original_audit="unbracketed",framework_budget_met=None,negative_audit_sha256=sha(report),updated=time.time()))
        print(json.dumps(dict(completed=324,receipt=sha(report),original_error=reason,available_npu=4)))


if __name__=="__main__":
    os.umask(0o077)
    main()
