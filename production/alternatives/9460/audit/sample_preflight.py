"""Read only the exact .6 preflight during its existing Program calls; never submit workload."""
import argparse
import json
from pathlib import Path
import re
import sys
import time
import urllib.request
import urllib.error


def read(p):
    return json.loads(p.read_bytes())


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def observe(inspector, run, runtime, variant):
    base=Path("/workspace/home/ride-production-260")
    check(re.fullmatch(r"ride-9460-private-[0-9a-f]{12}",run) and re.fullmatch("[0-9a-f]{64}",variant),"invalid generation or variant")
    active=read(base/"active.json")
    check(active["run"]==run and active["dashboard"]=="http://127.0.0.1:18675","private cluster changed")
    candidate=base/"p6-candidates"/variant
    campaign=candidate/"p6-study"/run
    setup=campaign/"study/setup-request-preflight"
    artifact=candidate/run
    if not (setup/"arm.json").exists():
        # An unsuccessful bootstrap can exit before this preflight exists.
        job="ride-p6-bootstrap-"+run.split("-")[-1]+"-"+variant[:12]
        key=Path(active["token_file"])
        check(key.resolve()==base/"management/ray.token","wrong dashboard credential")
        req=urllib.request.Request(active["dashboard"]+"/api/jobs/"+job,headers={"Authorization":"Bearer "+key.read_text().strip()})
        try:
            with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(req,timeout=4) as res:
                record=json.load(res)
        except urllib.error.HTTPError as exc:
            if exc.code!=404:raise
            return {"phase":"waiting_for_preflight"}
        check(record["submission_id"]==job,"unexpected bootstrap")
        if record["status"] in ("FAILED","SUCCEEDED","STOPPED"):
            return {"phase":"ended","job":job,"job_status":record["status"],"program_observation":None}
        return {"phase":"waiting_for_preflight"}
    if (artifact/"sse-drain/settled.json").exists():return {"phase":"ended"}
    arm=read(setup/"arm.json");action=read(setup/"activate.json")
    check(arm["runtime_id"]==runtime and arm["runtime"]=="http://127.0.0.1:18676" and arm["arm"]=="ride-request"
          and arm["endpoint"]=="http://127.0.0.1:18701" and action["operation_id"]=="request-preflight-activate","unbound study")
    jobs=[json.loads(r) for r in (setup/"owned.jsonl").read_bytes().splitlines()]
    bound,=[r for r in jobs if r["id"]==action["owner_id"]]
    match=re.fullmatch(r"(prod-[a-f0-9]{16})-perf-request",bound["id"])
    check(match and runtime in bound["job_id"],"unexpected actor owner")
    generation=campaign/"generations"/match[1]
    ready=read(generation/"ready.json")
    check(ready["job"]==arm["model_job"]==action["result"]["job_id"] and ready["application"]==arm["application"]
          and ready["versions"]["request_mod"]["sha256"]=="a4b5b14152689bb6f213516013d2c367a4898efc73e595cb09b636b9cf3a9df0","model or version differs")
    prefix="p6-sse-"+match[1]+"-"
    wait_for_existing_work=time.monotonic()+20
    while not (artifact/"sse-drain/before.json").exists():
        if time.monotonic()>=wait_for_existing_work:
            return {"phase":"waiting_for_programs"}
        time.sleep(.15)

    cfg=dict(workspace=arm["workspace"],application=arm["application"],management={"endpoint":arm["runtime"]},
             dashboard={"endpoint":active["dashboard"],"token_file":str(base/"management/ray.token")},
             controllers=[bound["id"]],model_services=[action["target"]["name"]],deployments=[arm["deployment"]],
             request={"endpoint":arm["endpoint"],"token_file":str(generation/"benchmark-credentials/request-preflight/request-writer")},
             action_ids=[action["operation_id"]],inspect_program_ids=True,inspect_resources=True)
    # Sample during this preflight only. No formal window is active; program lifetimes can be shorter than kubectl startup.
    deadline=time.monotonic()+25
    while not (artifact/"sse-drain/settled.json").exists() and time.monotonic()<deadline:
        got=inspector(cfg)
        if any(p["program_id"].startswith(prefix) for p in got.get("program_objects",[])):break
        time.sleep(.12)
    else:
        return {"phase":"ended"} if (artifact/"sse-drain/settled.json").exists() else {"phase":"waiting_for_programs"}

    check(got["run_id"]==runtime and got["application"]==ready["application"] and
          {x["job_id"] for x in got["jobs"]}=={bound["job_id"],ready["job"]} and got["resources"] and
          all(x["capacity"].get("NPU")==1 for x in got["resources"]) and
          got["request_actions"][0]["operation_id"]==action["operation_id"],"inspector scope/resources/actions not independently visible")
    return dict(phase="observed",sample=got,generation=run,variant=variant,model_job=ready["job"],controller_job=bound["job_id"])


def head(args):
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"control"))
    from operate import KUBE,invoke
    root=Path(__file__).resolve().parents[3]
    inspect_source=(root/"operations/inspect_runtime.py").read_bytes()
    local=Path(__file__).read_bytes()
    inline="exec(compile("+repr(inspect_source)+",'inspect_runtime','exec'), t:={'__name__':'inspect_runtime'});snapshot=t['snapshot'];"+           "exec(compile("+repr(local)+",'sample_preflight','exec'), v:={'__name__':'worker'});remote=v['observe'];"+           "import sys,json;print(json.dumps(remote(snapshot,*sys.argv[1:])))"
    pods=json.loads(invoke(KUBE+["get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)
    pod,=[p["metadata"]["name"] for p in pods["items"] if p["status"]["phase"]=="Running" and not p["metadata"].get("deletionTimestamp")]
    return json.loads(invoke(KUBE+["exec",pod,"-c","ray-head","--","/workspace/home/ride-production-260/venv/bin/python",
                 "-c",inline,args.run,args.runtime,args.variant]).stdout)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("run");p.add_argument("runtime");p.add_argument("variant")
    args=p.parse_args();prior=None
    while True:
        try: out=head(args)
        except Exception as err:
            if not isinstance(err,(TimeoutError,ConnectionError)):raise
            out={"phase":"unreachable"}
        if out["phase"]!=prior:print(json.dumps(out),flush=True);prior=out["phase"]
        if prior=="observed":break
        if prior=="ended":raise SystemExit(2)
        time.sleep(1 if prior=="waiting_for_programs" else 25)
