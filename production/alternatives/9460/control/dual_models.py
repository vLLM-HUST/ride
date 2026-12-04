"""Launch the existing RIDE ray-serve-llm adapter only after explicit dual-model handoff."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import time
import socket
from urllib.parse import quote

import requests

BASE=Path("/workspace/home/ride-production-260")
ASSETS=Path("/data/shared_upload/myc-ride-prod-260-assets")
SERVICE="ride-v01-9460-dual"
MODELS={"qwen-0.5b":"Qwen2.5-0.5B-Instruct","qwen-7b":"Qwen2.5-7B-Instruct"}
ENDPOINT="http://127.0.0.1:18671/"+SERVICE
DASHBOARD="http://127.0.0.1:18675"
MGMT="http://127.0.0.1:18676"


def check(ok, reason):
    if not ok:raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def sha_file(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda:f.read(4*1024*1024),b""):h.update(block)
    return h.hexdigest()


def seal(path, value):
    raw=json.dumps(value,sort_keys=True,separators=(",",":")).encode()
    if not path.exists():
        import tempfile
        with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as tmp:
            tmp.write(raw);tmp.flush();os.fsync(tmp.fileno())
        try:
            try:os.link(tmp.name,path)
            except FileExistsError:pass
        finally:Path(tmp.name).unlink(missing_ok=True)
    check(path.read_bytes()==raw,"state differs: "+path.name)


def configuration(paths):
    # The same validated compatibility hook and Ray 2.60 placement layout as the single-model test.
    source=str(BASE/"source")
    env={"PYTHONPATH":source+":/vllm-workspace/vllm","HF_HUB_OFFLINE":"1","TRANSFORMERS_OFFLINE":"1",
         "RAY_SERVE_VLLM023_COMPAT":"1","RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING":"0"}
    runtime={"env_vars":env,"worker_process_setup_hook":"ray_serve_compat023.install"}
    fixed={"num_replicas":1,"autoscaling_config":None}
    models=[]
    for name in MODELS:
        models.append(dict(model_loading_config={"model_id":name,"model_source":str(paths[name])},runtime_env=runtime,
                  placement_group_config={"bundles":[{"CPU":1}],"strategy":"STRICT_PACK"},
                  deployment_config={**fixed,"ray_actor_options":{"num_cpus":1,"resources":{"NPU":1}}},
                  engine_kwargs={"dtype":"float16","max_model_len":2048,"max_num_seqs":8,"gpu_memory_utilization":0.35,
                                 "enforce_eager":True,"tensor_parallel_size":1},log_engine_metrics=False))
    return dict(id=SERVICE,endpoint=ENDPOINT,external_scaler_enabled=False,
                args=dict(llm_configs=models,ingress_deployment_config={**fixed,"ray_actor_options":{"runtime_env":runtime}}))


def check_files(paths, locked):
    result={}
    for model, folder in paths.items():
        folder=Path(folder)
        check(folder.is_absolute() and folder.is_dir(),"missing model directory: "+model)
        expected=locked[model]
        actual={p.name for p in folder.glob("*.safetensors")}
        check(actual=={n for n in expected if n.endswith(".safetensors")}, "missing or extra weight shards: "+model)
        for n,d in expected.items():
            check(n==Path(n).name and sha_file(folder/n)==d,"artifact differs: "+model+"/"+n)
        if len(actual)>1:
            index=read(folder/"model.safetensors.index.json")["weight_map"]
            check(index and set(index.values())==actual,"weight index points to different shards")
        result[model]=dict(path=str(folder),verified_files=len(expected),weights=sorted(actual))
    return result


def get_apps(http, token):
    r=http.get(DASHBOARD+"/api/serve/applications/",headers={"Authorization":"Bearer "+token},timeout=10)
    r.raise_for_status()
    return r.json()


def check_runtime(row, exp):
    check(row["workspace"]=="admin/myc-ride-prod-260" and row["run_id"]==exp,"wrong RIDE Runtime")
    check(not any(c["job_status"] in ("PENDING","RUNNING") for c in row["controllers"]),
          "production default requires inactive Mods; retire only the owned observer before handoff")
    check(all(m["id"]==SERVICE for m in row["model_services"]), "another model is registered")


def bindings(args):
    a=read(BASE/"active.json")
    check(a["run"]==args.expected_generation and a["dashboard"]==DASHBOARD,"private Ray generation changed")
    topology=read(Path(a["scope"])/"topology.json")
    check(topology["uid"]=="d78af184-4292-470a-91a7-1b631a1de800" and len(topology["hosts"])>=2 and
          topology["nodes"][topology["head"]]["pod"]==socket.gethostname(),"two-host isolated topology required")
    auth=Path(a["token_file"]).read_text().strip()
    os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=auth)
    os.environ.pop("RAY_ADDRESS",None);os.environ.pop("RAY_API_SERVER_ADDRESS",None)
    from ride.sdk import RideClient
    import ray
    ray.init(address=a["gcs"],namespace="ride9460-dual-qualification",logging_level="ERROR")
    check(ray.__version__=="2.60.0" and ray.get_runtime_context().gcs_address==a["gcs"],"incorrect Ray session")
    scopes=[p.parent for p in (BASE/"control-state"/a["run"]).glob("*/runtime-owner.json") if read(p)["runtime"]==args.expected_runtime]
    check(len(scopes)==1,"Runtime ownership is ambiguous")
    scope=scopes[0]
    sdk=RideClient(MGMT,token=(scope/"management.token").read_text().strip(),timeout=10)
    status=sdk.status()
    check(status["run_id"]==args.expected_runtime,"Runtime changed")
    return a,auth,sdk,scope,topology


def command(args, locked):
    from urllib.parse import urlsplit
    a,token,sdk,scope,topology=bindings(args)
    import ray
    from ray import serve
    from ride.serve_model import Adapter
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    paths={"qwen-0.5b":Path(args.model_05),"qwen-7b":Path(args.model_7b)}
    config=configuration(paths)
    storage=scope/"models";storage.mkdir(mode=0o700,exist_ok=True)
    cfg_file=storage/"dual.json"
    with requests.Session() as http:
        http.trust_env=False
        status=sdk.status()
        if args.action=="retire-observer":
            row=sdk.controllers.describe("system-observer")
            check(row["job_id"]==args.expected_observer and row["type"]=="runtime-observer","unexpected observer identity")
            ack=sdk.controllers.stop("system-observer",expected_job_id=args.expected_observer)
            print(json.dumps(ack));return
        check_runtime(status,args.expected_runtime)
        apps=get_apps(http,token)
        if args.action in ("preflight","start"):
            existing=[m for m in status["model_services"] if m["id"]==SERVICE]
            # A recorded Job may be retried without another deployment.
            if not existing:
                check(not apps["applications"],"existing Serve application: wait for explicit smoke handoff")
                check(ray.available_resources().get("NPU")==4,"not all four reserved NPUs are free")
            check(set(locked)==set(MODELS),"incomplete frozen model manifest")
            seal(cfg_file,config)
            spec=dict(id=SERVICE,type="ray-serve-llm",model="qwen-0.5b",endpoint=ENDPOINT,executor="ray",num_cpus=0,
                      configuration=str(cfg_file),configuration_sha256=sha_file(cfg_file),resources={"node:__internal_head__":0.001},
                      runtime_env={"env_vars":{"PATH":str(BASE/"venv/bin")+os.pathsep+os.environ["PATH"],
                          "PYTHONPATH":str(BASE/"source")+":/vllm-workspace/vllm","RAY_SERVE_VLLM023_COMPAT":"1",
                          "RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING":"0","RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT":"-1"}})
            Adapter.load(spec)
            # The source module is sent by the operator as __main__, so its functions are cloudpickled by value.
            def inspect_assets():
                return dict(node=ray.get_runtime_context().get_node_id(),pod=socket.gethostname(),models=check_files(paths,locked))
            reader=ray.remote(num_cpus=0,max_retries=0)(inspect_assets)
            live={r["NodeManagerAddress"]:r["NodeID"] for r in ray.nodes() if r["Alive"] and r["Resources"].get("NPU")==1}
            check(set(live)==set(topology["nodes"]),"private worker membership drift")
            rows=[]
            for ip,node in sorted(live.items()):
                item=ray.get(reader.options(scheduling_strategy=NodeAffinitySchedulingStrategy(node,False)).remote())
                check(item["node"]==node and item["pod"]==topology["nodes"][ip]["pod"],"foreign artifact observer")
                rows.append(item)
            seal(storage/"files.json",rows)
            if args.action=="preflight":
                print(json.dumps(dict(config_sha256=spec["configuration_sha256"],workers=rows)));return
            if not existing:
                http_opts=apps.get("http_options") or {}
                if http_opts:
                    check(http_opts["port"]==18671 and http_opts["host"]=="127.0.0.1" and
                          http_opts["request_timeout_s"] in (-1,None),"unsafe existing proxy settings")
                serve.start(proxy_location="HeadOnly",http_options=dict(host="127.0.0.1",port=18671,request_timeout_s=-1))
            ack=sdk.models.start(SERVICE,spec,expected_job_id=None,operation_id="dual-start-"+a["run"])
            seal(storage/"owner.json",dict(job=ack["job_id"],runtime=args.expected_runtime,config=spec["configuration_sha256"]))
            print(json.dumps(ack));return
        owned=read(storage/"owner.json");row=sdk.models.describe(SERVICE)
        check(owned["runtime"]==args.expected_runtime and row["job_id"]==owned["job"],"unrelated model Job")
        if args.action=="stop":
            job=http.get(DASHBOARD+"/api/jobs/"+quote(owned["job"],safe=""),headers={"Authorization":"Bearer "+token},timeout=8)
            job.raise_for_status()
            identity=job.json()
            check(identity["submission_id"]==owned["job"] and identity["job_id"],"missing owned model Job ID")
            application=SERVICE+"-"+identity["job_id"]
            check(all(n==application for n,b in apps["applications"].items() if b.get("route_prefix")=="/"+SERVICE),
                  "route reassigned before stop")
            ack=sdk.models.stop(SERVICE,expected_job_id=owned["job"])
            deadline=time.monotonic()+300
            while time.monotonic()<deadline:
                remaining=get_apps(http,token)["applications"]
                stopped=sdk.models.describe(SERVICE)
                if (stopped["job_status"]=="STOPPED" and application not in remaining and
                        ray.available_resources().get("NPU")==4):
                    print(json.dumps(dict(ack=ack,stopped_job=owned["job"],application_absent=application,
                                          available_npu=4)));return
                time.sleep(1)
            raise RuntimeError("model shutdown and release are not reconciled")
        check(row["ready"] and row["job_status"]=="RUNNING","owned model Job not Ready")
        job=http.get(DASHBOARD+"/api/jobs/"+quote(owned["job"],safe=""),headers={"Authorization":"Bearer "+token},timeout=8)
        job.raise_for_status();j=job.json()
        check(j["submission_id"]==owned["job"] and j["status"]=="RUNNING","model owner Job missing from private dashboard")
        outer=http.get("http://127.0.0.1:8265/api/jobs/"+quote(owned["job"],safe=""),timeout=8)
        check(outer.status_code==404,"model Job also present on outer control plane")
        application=SERVICE+"-"+j["job_id"]
        app=apps["applications"][application]
        check(app["status"]=="RUNNING" and app["route_prefix"]==urlsplit(ENDPOINT).path,"Serve app/route differs from Job identity")
        catalog=http.get(ENDPOINT+"/v1/models",timeout=8); catalog.raise_for_status()
        check(sorted(m["id"] for m in catalog.json()["data"])==sorted(MODELS),"wrong model catalog")
        results={}
        for m in MODELS:
            matches=set(app["deployments"]) & {"LLMServer:"+m.replace(".","_"),"LLMServer:"+m}
            check(len(matches)==1,"target deployment missing or ambiguous")
            key=matches.pop()
            deployment=app["deployments"][key]
            ready=[r for r in deployment["replicas"] if r["state"]=="RUNNING"]
            check(len(ready)==deployment["target_num_replicas"]==1 and
                  deployment["deployment_config"]["ray_actor_options"]["resources"].get("NPU")==1,"replica allocation differs")
            responses=[]
            for streaming in (False, True):
                prompt=dict(model=m,messages=[dict(role="user",content="Name one planet.")],temperature=0,max_tokens=16,stream=streaming)
                if streaming:prompt["stream_options"]={"include_usage":True}
                with http.post(ENDPOINT+"/v1/chat/completions",json=prompt,timeout=None,stream=streaming) as res:
                    res.raise_for_status()
                    if not streaming:
                        r=res.json();text=r["choices"][0]["message"]["content"];usage=r["usage"];ident=r["id"]
                        check(r["model"]==m,"incorrect model response")
                    else:
                        text="";usage=None;done=False;ident=None
                        for line in res.iter_lines(chunk_size=1):
                            if not line.startswith(b"data:"):continue
                            payload=line[5:].strip()
                            if payload==b"[DONE]":done=True;break
                            r=json.loads(payload);check(r["model"]==m,"incorrect stream model")
                            if ident is None:ident=r["id"]
                            check(r["id"]==ident,"stream identity changed")
                            if r.get("choices"):text+=r["choices"][0]["delta"].get("content") or ""
                            if r.get("usage"):usage=r["usage"]
                        check(done,"stream interrupted")
                    check(text.strip() and usage and usage["completion_tokens"]>0 and usage["prompt_tokens"]>0,"missing real generation")
                    responses.append(dict(id=ident,stream=streaming,text=text,usage=usage))
            results[m]=dict(replica={k:ready[0][k] for k in ("actor_id","replica_id","node_id","pid")},responses=responses)
        check(len({r["replica"]["node_id"] for r in results.values()})==2 and ray.available_resources().get("NPU")==2,
              "expected separate whole-device model allocations")
        print(json.dumps(dict(job=owned["job"],application=application,endpoint=ENDPOINT,models=results,active_mods=[],
                              allocated_npu=2,outer_job_http=outer.status_code)))


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action",choices=["preflight","retire-observer","start","status","stop"])
    cli.add_argument("--expected-runtime",required=True);cli.add_argument("--expected-generation",required=True)
    cli.add_argument("--expected-observer")
    cli.add_argument("--model-05",default=str(ASSETS/MODELS["qwen-0.5b"]))
    cli.add_argument("--model-7b",default=str(ASSETS/MODELS["qwen-7b"]))
    args=cli.parse_args()
    if args.action=="retire-observer":check(args.expected_observer,"exact observer Job ID required")
    manifest=globals().get("MODEL_ARTIFACTS") or read(Path(__file__).with_name("dual-artifacts.json"))
    command(args,manifest)


if __name__=="__main__":
    main()
