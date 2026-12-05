"""Execute the next interleaved window on the exact already-running 9460 qualification shape."""
import argparse
import fcntl
import json
import os
import re
import subprocess
import sys
from pathlib import Path

from bridge import BASE,HERE,MGMT,NAME,STUDY,TOOLS,check,current,get,read,sha
from shape import manager


def run(tool,*arguments):
    subprocess.run([sys.executable,str(TOOLS/(tool+".py")),*map(str,arguments)],check=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("calibrate","freeze","next","window","audit"))
    for name in ("expected-run","expected-runtime","expected-binding"):
        parser.add_argument("--"+name,required=True)
    parser.add_argument("--manifest-sha256")
    parser.add_argument("--scope")
    parser.add_argument("--key")
    args=parser.parse_args()
    active,token=current(args.expected_run)
    client,state,_=manager(active,token)
    check(state["run_id"]==args.expected_runtime,"different Runtime")
    campaign=STUDY/active["run"]
    root=campaign/"study"
    calibration=args.action in ("calibrate","freeze")
    check(sha(root/"binding.json")==args.expected_binding,"different model binding")
    if not calibration:check(sha(root/"frozen.json")==args.manifest_sha256,"frozen campaign changed")
    sys.path.insert(0,str(TOOLS))
    from campaign import validate_manifest,save
    jobs=[] if calibration else validate_manifest(read(root/"frozen.json"))["jobs"]
    journal=campaign/"9460-formal.json"
    with (campaign/"operation.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        progress=read(journal) if journal.exists() else dict(seal=args.manifest_sha256,completed=[])
        done=progress["completed"]
        check(progress["seal"]==args.manifest_sha256 and done==[j["key"] for j in jobs[:len(done)]],
              "inconsistent formal checkpoint")
        if args.action=="next":
            print(json.dumps(dict(completed=len(done),total=len(jobs),next=jobs[len(done)] if len(done)<len(jobs) else None)));return
        if args.action=="audit":
            check(len(done)==len(jobs),"formal series incomplete")
            result=subprocess.run([sys.executable,str(TOOLS/"audit.py"),str(root),args.manifest_sha256])
            raise SystemExit(result.returncode)
        item={"arm":"ray-default","key":None} if calibration else jobs[len(done)]
        check(args.key==item["key"] and re.fullmatch(r"prod-[a-f0-9]{16}",args.scope or ""),"wrong formal window or scope")
        scope=campaign/"generations"/args.scope
        ready=read(scope/"ready.json")
        owner=read(scope/"application-owner.json")
        mode="native" if item["arm"]=="ray-default" else "capacity"
        check(owner["mode"]==mode and owner["runtime"]==args.expected_runtime and ready["job"]==owner["job"] and
              ready["private_run"]==active["run"] and ready["run"]==scope.name,"different release/application owner")
        apps=get(active["dashboard"]+"/api/serve/applications/",token)["applications"]
        app=apps[ready["application"]]
        check(set(apps)=={ready["application"]} and app["external_scaler_enabled"] and
              app["last_deployed_time_s"]==owner["epoch"],"live Serve epoch or writer drift")
        job=get(active["dashboard"]+"/api/jobs/"+owner["job"],token)
        check(job["status"]=="RUNNING" and job["job_id"]==owner["driver"],"model Job is not running")
        os.environ.update(RIDE_RUN_DIR=str(scope),RIDE_CAMPAIGN_DIR=str(campaign),RIDE_SHAPE=mode,
                          RIDE_HARDWARE_PROFILE="9460-ascend",RIDE_MODEL_URL=ready["endpoint"],
                          RIDE_DASHBOARD_URL=active["dashboard"],RIDE_MANAGEMENT_URL=MGMT,
                          RIDE_MANAGEMENT_TOKEN_FILE=str(scope/"management.token"),RIDE_APPLICATION=ready["application"])
        run("binding","verify",root)
        if calibration:
            os.environ["RIDE_RESUME_CALIBRATION"]="1"
            check(not any(c["job_status"] in ("RUNNING","PENDING") for c in state["controllers"]),"active Mod during native qualification")
            model=read(scope/"models.json")["args"]["llm_configs"][0]["model_loading_config"]
            run("measure",args.action,root,"--model",NAME,"--tokenizer",model["model_source"],"--ray-address",active["gcs"])
            print(json.dumps(dict(action=args.action,scope=scope.name,seal=sha(root/"frozen.json") if args.action=="freeze" else None)))
            return
        key=item["key"]
        # Partial or failed attempts remain immutable. Do not parse a partially written requests.jsonl as completed.
        check(not (root/("setup-"+key)).exists() and not (root/key).exists(),"prior window attempt exists; preserve evidence for independent review")
        try:
            run("capacity_arm","prepare",root,"--key",key,"--manifest-sha256",args.manifest_sha256)
            arm=read(root/("setup-"+key)/"arm.json")
            model=read(scope/"models.json")["args"]["llm_configs"][0]["model_loading_config"]
            run("measure","run",root,"--key",key,"--manifest-sha256",args.manifest_sha256,
                "--model",NAME,"--tokenizer",model["model_source"],"--endpoint",arm["endpoint"],"--ray-address",active["gcs"])
            run("access_records",root/key,"--ray-address",active["gcs"])
            if "request_id.py" in ready.get("versions",{}).get("request_mod",{}).get("source_sha256",{}):
                from audit import access_counts
                from measure import records
                before=read(root/key/"before.json")
                successful={r["request"] for r in records(root/key/"requests.jsonl") if r["outcome"]=="ok"}
                actual_replicas={r["replica_id"]:r for r in before["replicas"] if r["state"]=="RUNNING"}
                access_counts(read(root/key/"replica-access.json")["servers"],ready["application"],before["deployment"],successful,actual_replicas)
        finally:
            if (root/("setup-"+key)).exists():run("capacity_arm","remove",root,"--key",key)
        done.append(key)
        save(journal,progress)
        print(json.dumps(dict(completed=len(done),key=key,seal=args.manifest_sha256)))


if __name__=="__main__":main()
