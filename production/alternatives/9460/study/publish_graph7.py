"""Release the queued .7 matrix only after same-runtime soak, SDK, teardown and physical receipts."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from operate import HERE, REPO

GEN = "ride-9460-private-aaf2ac4617c8"
RUNTIME = "42266440b61d43beb4ac4055c29e7197"
MANAGER = "ride-9460-control-dd35c4587df1fbcb2c0d"
OUT = HERE.parent / "recovery/generation3/graph7"
LOCK = REPO / "production/wheels/9460-request-metrics7.json"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def source_receipt(folder):
    hashes = {}
    def read(name):
        data = (folder / (name + ".json")).read_bytes()
        hashes[name] = hashlib.sha256(data).hexdigest()
        return json.loads(data)
    manifest = read("completed-workload/manifest")
    job = manifest["model_job"]
    stopped = read("stopped")
    workload = read("independent-workload")
    sdk = read("p8")
    uninstall = read("p8-uninstalled")
    drivers = read("released-drivers")
    require(read("request-candidate") == json.loads(LOCK.read_bytes()), "different Request wheel")
    require(manifest["run"] == GEN and RUNTIME in job and read("operate_dual-start")["job_id"] == job, "different model owner")
    require(stopped["stopped_job"] == job and stopped["application_absent"] and stopped["available_npu"] == 4, "model teardown incomplete")
    require(workload["status"] in {"FAIL","PASS"} and workload["complete_denominator"] and
            workload["arrivals"] == workload["recorded_tasks"] > 0 and workload["all_60_minutes_busy"], "soak incomplete")
    require((sdk["runtime"],sdk["model_job"],sdk["generation"]) == (RUNTIME,job,GEN) and
            (uninstall["runtime_run_id"],uninstall["model_job"]) == (RUNTIME,job) and
            uninstall["generation"]["usage"]["completion_tokens"] > 0, "SDK/real inference receipts incomplete")
    devices = drivers["devices"]
    require(drivers["private_run"] == GEN and drivers["study"] == manifest["study"] and drivers["idle"] and
            len(devices) == len({(r["host"],r["pci"]) for r in devices}) == 4 and
            all(r["processes"] == [] and r["raw_sha256"] == hashlib.sha256(r["raw"].encode()).hexdigest() for r in devices),
            "four physical driver receipts required")
    return dict(private_run=GEN,runtime=RUNTIME,management_job=MANAGER,model_job=job,source_study=manifest["study"],
                result=workload["status"],hashes=hashes,physical=[{k:d[k] for k in ("host","pci","pod_uid")} for d in devices])


def main():
    if (OUT/"USER_STOP.json").exists():raise SystemExit("This campaign was stopped by its owner.")
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder",type=Path)
    p.add_argument("--wait-for-owner",action="store_true",help="wait without touching either active application")
    args=p.parse_args()
    owner_path=args.folder/"for-p6-owner.json"
    if args.wait_for_owner:
        while not owner_path.is_file():
            time.sleep(15)
    owner=json.loads(owner_path.read_bytes())
    require(owner["generation"] == GEN and owner["runtime"] == RUNTIME and owner["management_job"] == MANAGER and
            owner["handoff_to"] == "graph7" and owner["released"] is True,"missing explicit P5 owner handoff")
    receipt=source_receipt(args.folder)
    receipt["owner_sha256"]=hashlib.sha256(owner_path.read_bytes()).hexdigest()
    lock=(OUT/".publish.lock").open("a")
    fcntl.flock(lock,fcntl.LOCK_EX)
    if (OUT/"handoff-published.json").is_file():
        return
    def save(name,record):
        path=OUT/name
        if path.exists():
            require(json.loads(path.read_bytes()) == record, "previous receipt differs")
        else:
            with path.open("x") as f:
                json.dump(record,f,indent=2,sort_keys=True);f.write("\n")
    save("runtime.json",dict(private_run=GEN,runtime=RUNTIME,management_job=MANAGER))
    save("qualification-handoff.json",receipt)
    env=dict(os.environ,RIDE_P6_CANDIDATE_LOCK=str(LOCK),RIDE_P6_ENGINE_PROFILE=str(HERE/"ascend-decode-graph7.json"))
    command=[sys.executable,str(HERE/"operate_variant.py")]
    common=["--expected-run",GEN,"--expected-runtime",RUNTIME]
    original=json.loads((OUT/"bootstrap-submit.json").read_bytes())
    # Lost SSH acknowledgement after a write must never start another model or another Job.
    for attempt in range(9):
        try:
            status=json.loads(subprocess.check_output([*command,"status",*common],env=env))
            require(status["job"]==original["job"] and status["variant"]==original["variant"],"unexpected live candidate")
            if not status["handoff"]:
                subprocess.run([*command,"handoff",*common],check=True,env=env)
            break
        except subprocess.CalledProcessError:
            if attempt==8:raise
            time.sleep(20)
    done=dict(released=True,runtime=RUNTIME,previous_model=receipt["model_job"],exit_code=0)
    save("handoff-published.json",done)
    print(json.dumps(done))


if __name__ == "__main__":
    main()
