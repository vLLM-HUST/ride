"""Bind the three-Mod workload to the exact RIDE-managed dual model and generation."""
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
from urllib.parse import quote

from bridge import BASE,HERE,MGMT,TOOLS,check,current,get,keep,object_hash,private,read,sha

SERVICE="ride-v01-9460-dual-qualification"
def owned_service(rows,job):
    matches=[row["id"] for row in rows if row.get("job_id")==job]
    check(len(matches)==1 and re.fullmatch(re.escape(SERVICE)+r"(?:-[a-z0-9]+)*",matches[0]),"model Job must own one qualification service")
    return matches[0]


def capability(source,destination):
    check(source.is_file() and not source.is_symlink() and source.stat().st_uid==os.getuid()
          and source.stat().st_mode&0o077==0,"invalid scoped capability")
    if not destination.exists():os.link(source,destination)
    check(not destination.is_symlink() and destination.samefile(source),"writer capability differs from model")


def confirm_artifacts(files,topology,sources,lock):
    check(len(files)==4 and {r["pod"] for r in files}=={r["pod"] for r in topology.values()},"four deployment model inspections required")
    for r in files:
        for model_id,src in sources.items():
            evidence=r["models"][model_id]
            check({n:v["sha256"] for n,v in evidence["files"].items()}==lock[model_id] and evidence["verified_files"]==len(lock[model_id]) and evidence["path"]==src
                  and set(evidence["weights"])=={n for n in lock[model_id] if n.endswith(".safetensors")},"incomplete model file checks")


REQUEST_WHEEL="a2d95e8a9f7b575c4aa738b0a119646e6569888c3bed4fb996dac13c01b255c2"
REQUEST_MODULE="d63323ef4fc59a909c609b5ab172231687ece76e3502eb343a3e0b5f4c1140c7"


def request_binding(cfg,active,application,targets,required=False,geometry_required=False,sampler_required=False,request_wheel_sha256=None):
    traffic,=[r for r in cfg["args"]["llm_configs"] if r["model_loading_config"]["model_id"]=="qwen-7b"]
    environment=traffic.get("runtime_env",{}).get("env_vars",{})
    expected_sampler=request_wheel_sha256 or "f6c885d39c6b22dc4223664aac42c4c5c4675544225f51dd41bd6a086b1983bd"
    check(re.fullmatch("[0-9a-f]{64}",expected_sampler),"invalid sampler package identity")
    sampler=(traffic.get("log_engine_metrics") is False and traffic.get("server_cls")=="thunderagent_controller_mod.ride_managed.geometry_server.LLMServer"
             and environment.get("PYTHONPATH","").split(os.pathsep)[0]==str(BASE/"control/request-overlays"/expected_sampler))
    check(not sampler_required or sampler,"missing bound replica registry sampler")
    if traffic.get("log_engine_metrics") is not True and not sampler:
        check(not (required or geometry_required),"explicit Request metrics qualification requires the traffic engine exporter")
        return {}
    check(traffic["engine_kwargs"].get("disable_log_stats") is False,"traffic engine metrics are disabled")
    wheel=REQUEST_WHEEL;module_hash=REQUEST_MODULE
    geometry=traffic.get("runtime_env",{}).get("env_vars",{}).get("RIDE_KV_GEOMETRY_DIR")
    check(not geometry_required or geometry,"requested durable engine geometry omitted")
    if geometry:
        check(traffic.get("server_cls")=="thunderagent_controller_mod.ride_managed.geometry_server.LLMServer",
              "unexpected geometry observer class")
        path=Path(geometry)
        check(path.is_dir() and path.resolve()==path and path.name=="engine-geometry" and not path.stat().st_mode&0o077,
              "invalid engine geometry location")
        wheel="e34165e3f5a485ad45896c103c690ed8ef7195d773ca1c1759d28068aa1a5400"
        module_hash="f7f526a3169b6f8dcc5dc319d2b79867cc525ceebeb4c01ebb50b66fd9bc9866"
    if sampler:
        check(geometry and traffic["engine_kwargs"].get("disable_log_stats") is False,"replica registry sampler needs live engine stats")
        wheel=expected_sampler
        module_hash="4d89072e442218839e64dc648858530bdde84422d4a6dd1186f49c8dd2451c13"
        if request_wheel_sha256:
            descriptor=read(HERE/"mixed-request-lock.json")
            check(descriptor["sha256"]==wheel and descriptor["engine_sampler"]=="replica-registry"
                  and descriptor["geometry_source"]=="engine-init-record","unexpected Request source descriptor")
            module_hash=descriptor["source_sha256"]["ray_metrics.py"]
    overlay=BASE/"control/request-overlays"/wheel
    module=overlay/"thunderagent_controller_mod/ride_managed/ray_metrics.py"
    check(module.is_file() and sha(module)==module_hash,"wrong Request metrics overlay")
    binding=dict(type="ray-serve-vllm",dashboard=active["dashboard"],gcs=active["gcs"],
                 application=application,deployment=targets["qwen-7b"],model="qwen-7b")
    if geometry:binding["geometry_dir"]=geometry
    if sampler:binding["engine_sampler"]="replica-registry"
    return dict(request_metrics=binding,request_overlay=str(overlay),request_wheel_sha256=wheel)


def bind(args,active,token):
    from ride.sdk import RideClient
    from model_deployments import at_route
    from mixed_target import model_sources

    state_dir=BASE/"control-state"/active["run"]
    owners=[f for f in state_dir.glob("*/runtime-owner.json") if read(f)["runtime"]==args.expected_runtime]
    check(len(owners)==1,"expected one owned runtime")
    scope=owners[0].parent
    owner=read(owners[0])
    check(owner["run"]==active["run"] and owner["workspace"]=="admin/myc-ride-prod-260","wrong runtime owner")
    client=RideClient(MGMT,token=(scope/"management.token").read_text().strip(),timeout=10)
    state=client.status();service=owned_service(state["model_services"],args.expected_model_job)
    storage=scope/service;endpoint="http://127.0.0.1:18671/"+service
    model=client.models.describe(service)
    check(state["workspace"]==owner["workspace"] and state["run_id"]==owner["runtime"],"different live runtime")
    saved=read(storage/"owner.json");cfg=read(storage/"dual.json");job=args.expected_model_job
    check(saved["runtime"]==args.expected_runtime and saved["job"]==model["job_id"]==job and model["ready"] and model["endpoint"]==endpoint
          and saved["config"]==sha(storage/"dual.json"),"owned managed model is absent or configuration differs")
    observed=get(active["dashboard"]+"/api/jobs/"+quote(job,safe=""),token)
    check(observed["submission_id"]==job and observed["status"]=="RUNNING","managed model Job not live in private cluster")
    actual=service+"-"+observed["job_id"]
    apps=get(active["dashboard"]+"/api/serve/applications/",token)["applications"]
    check(set(apps)=={actual} and apps[actual]["status"]=="RUNNING" and
          apps[actual]["external_scaler_enabled"] is True,"requires exclusive qualified application with external scaling")
    targets=at_route(apps,actual,endpoint,model_sources(cfg))
    for model_id,name in targets.items():
        dep=apps[actual]["deployments"][name]
        check(dep["status"]=="HEALTHY" and dep["deployment_config"]["ray_actor_options"]["resources"]=={"NPU":1}
              and not dep["deployment_config"].get("autoscaling_config"),"unexpected replica ownership or placement")
    topology=read(Path(active["scope"])/"topology.json")["nodes"]
    pods=read(HERE/"npu-pods.json")
    check(set((r["uid"],ip,r["host"]) for ip,r in topology.items())==
          {(p["metadata"]["uid"],p["status"]["podIP"],p["spec"]["nodeName"]) for p in pods["items"]},"different workspace pod generation")
    lock=read(HERE/"mixed-model-lock.json")
    confirm_artifacts(read(storage/"files.json"),topology,model_sources(cfg),lock)
    generation="prod-"+object_hash([active["run"],job,apps[actual]["last_deployed_time_s"],args.expected_runtime])[:16]
    campaign=private(BASE/"mixed-study"/active["run"]/generation)
    run=private(campaign/generation);root=private(campaign/"study")
    keep(run/"head.json",active["gcs"]);keep(run/"models.json",cfg);keep(run/"npu-pods.json",pods)
    keep(run/"mixed-model-lock.json",lock)
    keep(run/"ready.json",dict(run=generation,private_run=active["run"],job=job,models=list(targets),management=MGMT,dashboard=active["dashboard"],
                               application=actual,endpoint=endpoint,deployments=targets,epoch=apps[actual]["last_deployed_time_s"],
                               **request_binding(cfg,active,actual,targets,args.require_request_metrics,args.require_geometry,args.require_engine_sampler,args.request_wheel_sha256)))
    capability(scope/"management.token",run/"management.token");capability(storage/"kv-writer.token",run/"kv-writer.token")
    os.environ.update(RIDE_RUN_DIR=str(run),RIDE_CAMPAIGN_DIR=str(campaign),RIDE_HARDWARE_PROFILE="9460-ascend",
                      RIDE_SHAPE="mixed",RIDE_MODEL_URL=endpoint,RIDE_DASHBOARD_URL=active["dashboard"],RIDE_APPLICATION=actual)
    return root,run


def execute(args,active,token):
    sys.path.insert(0,str(TOOLS))
    if args.action=="remove":
        # Already-owned Mods must remain removable after a replica or model health failure.
        scopes=[]
        for r in (BASE/"mixed-study"/active["run"]).glob("*/prod-*/ready.json"):
            record=read(r)
            root=r.parent.parent/"study"
            ledger=root/"fixture/scope.json"
            if record.get("private_run")==args.expected_run and record.get("job")==args.expected_model_job and ledger.is_file() and read(ledger)["runtime_id"]==args.expected_runtime:
                scopes.append((root,r.parent))
        check(len(scopes)==1,"cannot uniquely locate previously owned fixture")
        root,run=scopes[0]
        os.environ.update(RIDE_RUN_DIR=str(run),RIDE_CAMPAIGN_DIR=str(root.parent),RIDE_HARDWARE_PROFILE="9460-ascend")
    else:
        root,run=bind(args,active,token)
    result=dict(run=run.name,private_run=active["run"],root=str(root),action=args.action)
    if args.action=="check":
        print("RIDE_MIXED "+json.dumps(result));return
    with (root.parent/"qualification.lock").open("a") as guard:
        fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if args.action.startswith("trace7-"):
            check(args.require_engine_sampler and args.request_wheel_sha256=="3f0983558847059fbb4156ff06d1c3a86aa590f6775f3249cab8ab8483fa7234",
                  "qualification requires the exact .7 candidate")
            cli=["trace_seven.py",args.action.removeprefix("trace7-"),str(run),str(root/"trace7r2")]
        elif args.action=="single-program":
            check(args.require_engine_sampler and args.request_wheel_sha256 and not (root/"mixed-plan.json").exists(),
                  "supplement requires its own model epoch and candidate")
            os.environ["RIDE_DIAGNOSTIC_DASHBOARD_TOKEN_FILE"]=active["token_file"]
            cli=["single_program.py",str(root/"single-program"),str(run),str(HERE/"inspect_runtime.py")]
        elif args.action=="native-writer":
            check(args.require_engine_sampler and args.request_wheel_sha256,"requires the locked maintenance model")
            cli=["native_conflict.py",str(run),str(root/"native-writer")]
        elif args.action=="cancel":
            cli=["cancel_probe.py","--output",str(run/"results"/"cancel-probe")]
        elif args.action=="cancel-wait":
            check(args.require_engine_sampler and args.request_wheel_sha256,"requires a locked Request candidate")
            cli=["cancel_waiting.py","--study",str(root)]
        elif args.action=="handoff":
            check(args.require_geometry and args.require_engine_sampler and args.request_wheel_sha256,
                  "replica handoff requires an exact metrics-aware wheel")
            cli=["replica_handoff.py","--source",str(run),"--study",str(root)]
        elif args.action in ("setup","remove","precheck"):
            cli=["fixture.py","setup" if args.action=="precheck" else args.action,"--root",str(root),"--scope",str(run),"--expected-run",run.name]
            if args.action=="precheck":cli.append("--precheck-only")
        else:
            cli=["mixed.py",args.action,str(root)]
        if args.action in ("run","audit"):
            check(re.fullmatch("[a-f0-9]{64}",args.manifest_sha256 or ""),"expected immutable formal workload seal")
            cli+=["--manifest-sha256",args.manifest_sha256,"--output",str(root/"mixed-run")]
        subprocess.run([sys.executable,str(TOOLS/cli[0]),*cli[1:]],check=True)
        if args.action in ("freeze","run","audit"):result["seal"]=sha(root/"mixed-plan.json")
        if args.action=="audit":result["audit"]=read(root/"mixed-run/dynamic-audit.json")
    print("RIDE_MIXED "+json.dumps(result))


def main():
    p=argparse.ArgumentParser()
    p.add_argument("action",choices=("check","trace7-start","trace7-fault","trace7-remove","single-program","native-writer","calibrate","precheck","handoff","cancel-wait","setup","freeze","run","audit","remove","cancel"));p.add_argument("--submit",action="store_true")
    for k in ("expected-run","expected-runtime","expected-model-job","operation"):p.add_argument("--"+k,required=True)
    p.add_argument("--request-wheel-sha256")
    p.add_argument("--manifest-sha256");p.add_argument("--require-request-metrics",action="store_true");p.add_argument("--require-geometry",action="store_true");p.add_argument("--require-engine-sampler",action="store_true");args=p.parse_args()
    active,token=current(args.expected_run)
    if not args.submit:execute(args,active,token);return
    import requests
    check(re.fullmatch("[a-z0-9][a-z0-9-]{0,40}",args.operation),"invalid operation ID")
    session=requests.Session();session.trust_env=False;session.headers["Authorization"]="Bearer "+token
    base=active["dashboard"];api=base+"/api/jobs/"
    check(get(base+"/api/version",token)["ray_version"]=="2.60.0","wrong private Ray dashboard")
    job="ride-mixed-"+active["run"].split("-")[-1]+"-"+args.operation
    cmd=shlex.join([str(BASE/"venv/bin/python"),"-u",str(Path(__file__).resolve()),*[a for a in sys.argv[1:] if a!="--submit"]])
    seen=next((r for r in get(api,token) if r["submission_id"]==job),None)
    if seen is None:
        response=session.post(api,json=dict(submission_id=job,entrypoint=cmd,entrypoint_num_cpus=0,
                    entrypoint_resources={"node:__internal_head__":.001}),timeout=15);response.raise_for_status()
    while True:
        row=get(api+job,token);check(row["entrypoint"]==cmd,"another operation owns this Job")
        if row["status"] not in ("PENDING","RUNNING"):break
        time.sleep(3)
    text=get(api+job+"/logs",token)["logs"].replace(token,"[REDACTED]")
    if row["status"]!="SUCCEEDED":raise RuntimeError(job+" "+row["status"]+"; inspect its private scoped evidence")
    receipt,=[json.loads(l.removeprefix("RIDE_MIXED ")) for l in text.splitlines() if l.startswith("RIDE_MIXED ")]
    print(json.dumps({"job":job,"result":receipt}))


if __name__=="__main__":main()
