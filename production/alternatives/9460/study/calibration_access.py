"""Attach an exact request-to-replica access receipt to each sealed native calibration point."""
import argparse
import fcntl
import os
import sys
import time

from bridge import ARTIFACT, STUDY, TOOLS, VARIANT, check, current, read, sha


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--expected-run",required=True)
    p.add_argument("--expected-runtime",required=True)
    p.add_argument("--expected-binding",required=True)
    args=p.parse_args()
    active,_=current(args.expected_run)
    root=STUDY/args.expected_run/"study"
    bound=read(ARTIFACT/args.expected_run/"binding-receipt.json")
    check(VARIANT and bound["native_owner"]["runtime"]==args.expected_runtime and
          bound["binding_sha256"]==args.expected_binding==sha(root/"binding.json"),"unrelated native calibration")
    import ray
    sys.path.insert(0,str(TOOLS))
    import access_records
    from audit import batch
    from measure import C,calibration_plan
    ray.init(address=active["gcs"],logging_level="ERROR")
    ray.cloudpickle.register_pickle_by_value(access_records)
    with (root.parent/"calibration-access.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        for i,_ in enumerate(C["rate_grid"]):
            item=calibration_plan(i)
            folder=root/item["key"]
            end=time.monotonic()+900
            while not (folder/"after.json").is_file():
                if (root/"frozen.json").is_file():return
                check(time.monotonic()<end,"native calibration did not seal a new point")
                time.sleep(4)
            meta=read(folder/"run.json")
            check(meta["binding"]==args.expected_binding and all(meta[k]==v for k,v in item.items()),"unexpected window")
            if not (folder/"replica-access.json").exists():
                access_records.collect(folder,active["gcs"])
            result=batch(root,item)
            print(item["key"],result["completed"],result["counts"],flush=True)
            if not result["sustainable"]:return


if __name__=="__main__":
    os.umask(0o077)
    main()
