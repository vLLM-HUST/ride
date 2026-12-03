"""Operate one RIDE model service on a verified workspace; preserve all other Jobs."""
import argparse
import json
from pathlib import Path
import time
import sys

from deployment_identity import verify_live
from ride.sdk import RideClient
from ride.serve_model import Adapter


def wait_for(fetch, predicate, seconds):
    end = time.monotonic() + seconds
    while True:
        observed = fetch()
        if predicate(observed):
            return observed
        if time.monotonic() >= end:
            raise TimeoutError(f"Management observation timed out: {observed}")
        time.sleep(2)


def execute(mode, plan, folder, dry):
    spec = plan["model_service"]
    config, _ = Adapter.load(spec)
    action = {"operation":mode,"service":spec["id"],"endpoint":config["endpoint"]}
    if dry:
        return dict(action, status="DRY_RUN", command=Adapter.command(spec))
    if plan.get("status") != "FROZEN":
        raise ValueError("Target identity and runtime have not been frozen")
    binding = verify_live(plan)
    client = RideClient(plan["address"],timeout=15)
    status = client.status()
    if status.get("run_id") != plan["management_run_id"] or not plan["management_run_id"]:
        raise ValueError("Management run identity differs")
    if mode == "accept":
        import subprocess
        row = client.models.describe(spec["id"])
        ids = Adapter.load(spec)[1]
        if row.get("ready") is not True:
            raise ValueError("RIDE model service is not Ready")
        if len(ids) != 2:
            raise ValueError("Use the independent replicas, sample and distribution probes for the four-replica profile")
        command = [sys.executable,str(Path(__file__).resolve().parents[1]/"acceptance/verify_v01.py"),
                   "chat","--base-url",spec["endpoint"],"--output",str(folder/"dual-chat.json")]
        for model in ids:
            command.extend(["--model",model])
        subprocess.run(command,check=True)
        return dict(action,observation="Dual Chat subcheck passed",gate="G1 INCOMPLETE")
    receipt = folder / "owned-model.json"
    if mode == "deploy":
        if receipt.exists():
            raise ValueError("Existing submission receipt; reconcile before retrying")
        operation = "v01-start-"+plan["run_id"]
        with receipt.open("x") as file:
            json.dump(dict(operation=operation,binding=binding,service=spec["id"]),file)
        started = client.models.start(spec["id"],spec,operation_id=operation,expected_job_id=None)
        if not started.get("job_id"):
            raise ValueError("Missing owned Job id")
        # Preserve the submission intent in case the acknowledgement write is interrupted.
        with (folder/"owned-job.json").open("x") as file:
            json.dump(dict(operation=operation,job_id=started["job_id"],service=spec["id"],
                           run_id=plan["run_id"],management_run_id=plan["management_run_id"],binding=binding),file)
        def ready(observation):
            if observation["job_id"] != started["job_id"] or observation["job_status"] in ("FAILED","STOPPED","SUCCEEDED"):
                raise RuntimeError("Model Job lost or terminated: "+str(observation))
            return observation["ready"] is True
        return dict(action,observation=wait_for(lambda:client.models.describe(spec["id"]),ready,plan["startup_seconds"]))
    owned = json.loads((folder/"owned-job.json").read_text())
    if (owned["binding"],owned["service"],owned["run_id"],owned["management_run_id"]) != (binding,spec["id"],plan["run_id"],plan["management_run_id"]):
        raise ValueError("Target differs from the recorded Job")
    job = owned["job_id"]
    client.models.stop(spec["id"],expected_job_id=job)
    # A Job stop acknowledgement alone does not prove Serve removed the detached application.
    from urllib.request import urlopen
    from urllib.parse import quote
    def observe_stop():
        with urlopen(plan["ray_address"].rstrip("/")+"/api/jobs/"+quote(job,safe=""),timeout=5) as resp:
            actual=json.load(resp)
        with urlopen(config["endpoint"].rsplit("/",1)[0]+"/-/routes",timeout=5) as resp:
            routes=json.load(resp)
        with urlopen(plan["ray_address"].rstrip("/")+"/api/serve/applications/",timeout=5) as resp:
            applications=json.load(resp)["applications"]
        remaining=[key for key,app in applications.items() if app.get("route_prefix")=="/"+spec["id"]]
        return {"status":actual["status"],"route_present":"/"+spec["id"] in routes,"remaining_apps":remaining}
    result = wait_for(observe_stop,lambda r:r["status"] in ("STOPPED","FAILED","SUCCEEDED") and
                      not r["route_present"] and not r["remaining_apps"],120)
    return dict(action,observation=result)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=["deploy","accept","cleanup"])
    parser.add_argument("plan",type=Path)
    parser.add_argument("evidence",type=Path)
    parser.add_argument("--dry-run",action="store_true")
    args=parser.parse_args()
    args.evidence.mkdir(parents=True,exist_ok=True)
    record=args.evidence/(args.mode+("-dry" if args.dry_run else "")+".json")
    with record.open("x") as file:
        try:
            result=execute(args.mode,json.loads(args.plan.read_text()),args.evidence,args.dry_run)
        except Exception as error:
            json.dump({"operation":args.mode,"status":"INCOMPLETE","error":str(error)},file)
            print(type(error).__name__,str(error))
            return 3
        json.dump(result,file,indent=2)
        print(json.dumps(result))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
