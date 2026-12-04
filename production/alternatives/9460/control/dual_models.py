"""Launch the existing RIDE ray-serve-llm adapter only after explicit dual-model handoff."""
import argparse
import hashlib
import json
import os
import re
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


def target(profile,revision=None):
    check(profile in ("dual","three-mod"),"unknown deployment profile")
    name=SERVICE if profile=="dual" else SERVICE+"-qualification"
    if revision:
        check(re.fullmatch(r"[a-z][a-z0-9]{0,15}",revision),"invalid configuration revision")
        name+="-"+revision
    return name,"http://127.0.0.1:18671/"+name


def kv_key(path):
    import secrets
    if not path.exists():
        try:
            with os.fdopen(os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600),"w") as f:
                f.write(secrets.token_hex(32))
        except FileExistsError:
            pass
    check(not path.is_symlink() and path.is_file() and path.stat().st_mode & 0o077==0
          and path.stat().st_uid==os.getuid() and len(path.read_bytes())>=32, "unsafe KV-only credential")


def runtime_pythonpath():
    original=os.environ.get("PYTHONPATH","").split(os.pathsep)
    # Preserve the platform CANN ABI paths. Do not inherit relative or user-injected packages.
    system=[p for p in original if p.startswith("/usr/local/Ascend/") and ".." not in Path(p).parts]
    return os.pathsep.join(dict.fromkeys([str(BASE/"source"),"/vllm-workspace/vllm",*system]))


GEOMETRY_OVERLAY=BASE/"control/request-overlays"/"e34165e3f5a485ad45896c103c690ed8ef7195d773ca1c1759d28068aa1a5400"


SAMPLER_OVERLAY=BASE/"control/request-overlays"/"f6c885d39c6b22dc4223664aac42c4c5c4675544225f51dd41bd6a086b1983bd"


def configuration(paths,profile="dual",credential=None,revision=None,request_metrics=False,geometry=None,engine_sampler=False,request_wheel_sha256=None):
    # The same validated compatibility hook and Ray 2.60 placement layout as the single-model test.
    env={"PYTHONPATH":runtime_pythonpath(),"HF_HUB_OFFLINE":"1","TRANSFORMERS_OFFLINE":"1",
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
    if request_metrics:
        check(profile=="three-mod" and revision,"request telemetry requires a separately named qualification binding")
        traffic=next(row for row in models if row["model_loading_config"]["model_id"]=="qwen-7b")
        check(not engine_sampler or geometry,"replica registry sampler requires initialized engine geometry")
        overlay=SAMPLER_OVERLAY if engine_sampler else GEOMETRY_OVERLAY
        if request_wheel_sha256:
            check(engine_sampler and re.fullmatch("[0-9a-f]{64}",request_wheel_sha256),"invalid Request sampler artifact")
            overlay=BASE/"control/request-overlays"/request_wheel_sha256
        traffic["log_engine_metrics"]=not engine_sampler
        traffic["engine_kwargs"]["disable_log_stats"]=False
        if geometry is not None:
            traffic["server_cls"]="thunderagent_controller_mod.ride_managed.geometry_server.LLMServer"
            traffic["runtime_env"]={**runtime,"env_vars":{**env,"RIDE_KV_GEOMETRY_DIR":str(geometry),
                "PYTHONPATH":str(overlay)+os.pathsep+env["PYTHONPATH"]}}
    if profile=="three-mod":
        check(credential and Path(credential).is_absolute(),"qualification needs an absolute private KV credential file")
        guarded=next(r for r in models if r["model_loading_config"]["model_id"]=="qwen-0.5b")
        guarded["server_cls"]="ride_serve_kv.guarded_server.LLMServer"
        # Ray 2.60 routes metrics to ray.util.metrics when enabled. The guard reads
        # the native vLLM Prometheus counters inside this exact replica instead.
        guarded["engine_kwargs"]["disable_log_stats"]=False
        if request_metrics:
            # vLLM 0.23 logs the engine request ID only after its abort RPC completes.
            guarded["engine_kwargs"]["enable_log_requests"]=True
        guarded["runtime_env"]={**runtime,"env_vars":{**env,"RIDE_KV_RESET_TOKEN_FILE":str(credential)}}
    service,endpoint=target(profile,revision)
    return dict(id=service,endpoint=endpoint,external_scaler_enabled=profile=="three-mod",
                args=dict(llm_configs=models,ingress_deployment_config={**fixed,"ray_actor_options":{"runtime_env":runtime}}))


def fingerprint(path):
    st=path.stat()
    return [st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns]


def check_files(paths, locked, previous=None):
    result={}
    for model, folder in paths.items():
        folder=Path(folder)
        check(folder.is_absolute() and folder.is_dir(),"missing model directory: "+model)
        expected=locked[model]
        actual={p.name for p in folder.glob("*.safetensors")}
        check(actual=={n for n in expected if n.endswith(".safetensors")}, "missing or extra weight shards: "+model)
        manifest={}
        for n,d in expected.items():
            check(n==Path(n).name,"unsafe artifact path")
            file=folder/n
            before=fingerprint(file)
            cached=(previous or {}).get(model,{}).get("files",{}).get(n)
            observed=cached["sha256"] if cached and cached["identity"]==before else sha_file(file)
            check(observed==d and fingerprint(file)==before,"artifact differs: "+model+"/"+n)
            manifest[n]=dict(sha256=observed,identity=before)
        if len(actual)>1:
            index=read(folder/"model.safetensors.index.json")["weight_map"]
            check(index and set(index.values())==actual,"weight index points to different shards")
        result[model]=dict(path=str(folder),verified_files=len(expected),weights=sorted(actual),files=manifest)
    return result


def get_apps(http, token):
    r=http.get(DASHBOARD+"/api/serve/applications/",headers={"Authorization":"Bearer "+token},timeout=10)
    r.raise_for_status()
    return r.json()


SMOKE="myc-ride-9460-qwen"


def neighbor_identity(http, token, active, apps, enabled):
    if SMOKE not in apps["applications"]:
        return None
    check(enabled,"existing smoke service requires --preserve-smoke")
    app=apps["applications"][SMOKE]
    record=read(BASE/"serving"/("owner-"+active["run"]+".json"))
    check((record["app"],record["gcs"],record["deployed"])==(SMOKE,active["gcs"],app["last_deployed_time_s"])
          and app["route_prefix"]=="/"+SMOKE and app["status"]=="RUNNING","external smoke owner or epoch differs")
    job=SMOKE+"-"+record["sha256"][:12]
    response=http.get(DASHBOARD+"/api/jobs/"+job,headers={"Authorization":"Bearer "+token},timeout=8)
    response.raise_for_status();observed=response.json()
    check(observed["job_id"]==record["job_id"] and observed["submission_id"]==job and observed["status"]=="RUNNING",
          "external smoke model Job mismatch")
    candidates=[key for key in app["deployments"] if key in ("LLMServer:qwen-0_5b","LLMServer:qwen-0.5b")]
    check(len(candidates)==1, "ambiguous external smoke deployment")
    dep=app["deployments"][candidates[0]]
    rows=[r for r in dep["replicas"] if r["state"]=="RUNNING"]
    check(dep["target_num_replicas"]==len(rows)==1 and
          dep["deployment_config"]["ray_actor_options"]["resources"].get("NPU")==1,"external allocation drift")
    return dict(app=SMOKE,job=job,deployed=record["deployed"],actor=rows[0]["actor_id"],npu=1)


def smoke_generation(http):
    res=http.post("http://127.0.0.1:18671/"+SMOKE+"/v1/chat/completions",
                  json=dict(model="qwen-0.5b",messages=[dict(role="user",content="Name one planet.")],
                            max_tokens=8,temperature=0),timeout=None)
    res.raise_for_status();r=res.json()
    check(r["model"]=="qwen-0.5b" and r["choices"][0]["message"]["content"].strip() and
          r["usage"]["completion_tokens"]>0,"external smoke generation failed")
    return dict(id=r["id"],model=r["model"],text=r["choices"][0]["message"]["content"],usage=r["usage"])


def check_runtime(row, exp, service=SERVICE):
    check(row["workspace"]=="admin/myc-ride-prod-260" and row["run_id"]==exp,"wrong RIDE Runtime")
    check(not any(c["job_status"] in ("PENDING","RUNNING") for c in row["controllers"]),
          "production default requires inactive Mods; retire only the owned observer before handoff")
    check(all(m["id"]==service or m["job_status"] in ("STOPPED","SUCCEEDED","FAILED") for m in row["model_services"]), "another model is registered")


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


def deployment_attempt(storage, release, previous):
    if release=="first":
        check(previous is None,"initial release has no predecessor")
        return storage
    check(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}",release) and previous,
          "subsequent release requires a bounded label and exact previous model Job")
    receipts=[f for f in [storage/"owner.json",*storage.glob("attempts/*/owner.json")] if f.exists() and read(f)["job"]==previous]
    check(len(receipts)==1,"previous model Job is not owned by this service")
    attempt=storage/"attempts"/release
    attempt.mkdir(mode=0o700,parents=True,exist_ok=True)
    seal(attempt/"predecessor.json",{"job":previous})
    return attempt


def command(args, locked):
    from urllib.parse import urlsplit
    a,token,sdk,scope,topology=bindings(args)
    import ray
    from ray import serve
    from ride.serve_model import Adapter
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    paths={"qwen-0.5b":Path(args.model_05),"qwen-7b":Path(args.model_7b)}
    service,endpoint=target(args.profile,args.binding_revision)
    storage=scope/service;storage.mkdir(mode=0o700,exist_ok=True)
    attempt=deployment_attempt(storage,args.release,args.previous_job)
    writer=storage/"kv-writer.token"
    check(not args.engine_sampler or args.engine_geometry,"replica registry sampler requires scoped geometry")
    overlay=SAMPLER_OVERLAY if args.engine_sampler else GEOMETRY_OVERLAY
    if args.request_wheel_sha256:
        check(args.engine_sampler and re.fullmatch("[0-9a-f]{64}",args.request_wheel_sha256),"invalid model package binding")
        overlay=BASE/"control/request-overlays"/args.request_wheel_sha256
    geometry=storage/"engine-geometry" if args.engine_geometry else None
    if geometry:
        check(args.request_metrics and args.binding_revision,"durable geometry requires a fresh instrumented qualification binding")
        if args.action in ("start","preflight"):geometry.mkdir(mode=0o700,exist_ok=True)
        check(geometry.is_dir() and not geometry.is_symlink() and not geometry.stat().st_mode&0o077,"missing private geometry directory")
    config=configuration(paths,args.profile,writer,args.binding_revision,args.request_metrics,geometry,args.engine_sampler,args.request_wheel_sha256)

    cfg_file=storage/"dual.json"
    with requests.Session() as http:
        http.trust_env=False
        status=sdk.status()
        if args.action=="retire-observer":
            row=sdk.controllers.describe("system-observer")
            check(row["job_id"]==args.expected_observer and row["type"]=="runtime-observer","unexpected observer identity")
            ack=sdk.controllers.stop("system-observer",expected_job_id=args.expected_observer)
            print(json.dumps(ack));return
        apps=get_apps(http,token)
        neighbor=neighbor_identity(http,token,a,apps,args.preserve_smoke)
        protected=storage/"preserved-smoke.json"
        if protected.exists():
            check(neighbor==read(protected),"protected smoke service or replica changed")
        free_if_ours_absent=4-(neighbor["npu"] if neighbor else 0)
        if args.action=="handoff-check":
            check(neighbor is not None and set(apps["applications"])=={SMOKE} and
                  ray.available_resources().get("NPU")==free_if_ours_absent==3,"warm handoff needs one live smoke and three free NPUs")
            print(json.dumps(dict(protected=neighbor,real_response=smoke_generation(http),free_npu=3,needed_npu=2,
                                  private_generation=a["run"],runtime=status["run_id"],external_service_modified=False)));return
        if args.action=="mod-lifecycle":
            check(args.profile=="three-mod" and args.role,"lifecycle requires qualification profile and official Mod role")
            status=dict(status,controllers=[c for c in status["controllers"] if c["id"]!="qualification-"+args.role])
        check_runtime(status,args.expected_runtime,service)
        if args.action in ("preflight","start"):
            existing=[m for m in status["model_services"] if m["id"]==service]
            # A recorded Job may be retried without another deployment.
            starting_fresh=not existing
            if args.previous_job and not (attempt/"owner.json").exists():
                check(len(existing)==1 and existing[0]["job_id"]==args.previous_job and
                      existing[0]["job_status"] in ("STOPPED","SUCCEEDED","FAILED"),"predecessor is not terminal")
                starting_fresh=True
            if starting_fresh:
                check(set(apps["applications"])==({SMOKE} if neighbor else set()),
                      "unrecognized existing Serve application")
                check(ray.available_resources().get("NPU")==free_if_ours_absent,"reserved accelerators in use by another workload")
                if args.preserve_smoke:
                    check(neighbor is not None,"designated smoke service must be live during warm handoff")
                    seal(storage/"preserved-smoke.json",neighbor)
                    check(smoke_generation(http)["id"],"external service pre-deployment response missing")
            check(set(locked)==set(MODELS),"incomplete frozen model manifest")
            if args.profile=="three-mod":kv_key(writer)
            seal(cfg_file,config)
            spec=dict(id=service,type="ray-serve-llm",model="qwen-0.5b",endpoint=endpoint,executor="ray",num_cpus=0,
                      configuration=str(cfg_file),configuration_sha256=sha_file(cfg_file),resources={"node:__internal_head__":0.001},
                      runtime_env={"env_vars":{"PATH":str(BASE/"venv/bin")+os.pathsep+os.environ["PATH"],
                          "PYTHONPATH":(str(overlay)+os.pathsep if geometry else "")+runtime_pythonpath(),"RAY_SERVE_VLLM023_COMPAT":"1",
                          "RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING":"0","RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT":"-1"}})
            Adapter.load(spec)
            # The source module is sent by the operator as __main__, so its functions are cloudpickled by value.
            def inspect_assets(prior):
                return dict(node=ray.get_runtime_context().get_node_id(),pod=socket.gethostname(),models=check_files(paths,locked,prior))
            reader=ray.remote(num_cpus=0,max_retries=0)(inspect_assets)
            live={r["NodeManagerAddress"]:r["NodeID"] for r in ray.nodes() if r["Alive"] and r["Resources"].get("NPU")==1}
            check(set(live)==set(topology["nodes"]),"private worker membership drift")
            rows=[]
            for ip,node in sorted(live.items()):
                receipt=storage/("asset-"+node+".json")
                prior=read(receipt)["models"] if receipt.exists() else None
                item=ray.get(reader.options(scheduling_strategy=NodeAffinitySchedulingStrategy(node,False)).remote(prior))
                check(item["node"]==node and item["pod"]==topology["nodes"][ip]["pod"],"foreign artifact observer")
                seal(receipt,item)
                rows.append(item)
            seal(storage/"files.json",rows)
            if args.action=="preflight":
                print(json.dumps(dict(config_sha256=spec["configuration_sha256"],workers=rows)));return
            if starting_fresh:
                http_opts=apps.get("http_options") or {}
                if http_opts:
                    check(http_opts["port"]==18671 and http_opts["host"]=="127.0.0.1" and
                          http_opts["request_timeout_s"] in (-1,None),"unsafe existing proxy settings")
                if neighbor:
                    check(http_opts and http_opts["port"]==18671,"protected smoke proxy is absent")
                else:
                    serve.start(proxy_location="HeadOnly",http_options=dict(host="127.0.0.1",port=18671,request_timeout_s=-1))
            op=service+"-start-"+a["run"]+("" if args.release=="first" else "-"+args.release)
            ack=sdk.models.start(service,spec,expected_job_id=args.previous_job,operation_id=op)
            seal(attempt/"owner.json",dict(job=ack["job_id"],runtime=args.expected_runtime,config=spec["configuration_sha256"]))
            print(json.dumps(ack));return
        owned=read(attempt/"owner.json");row=sdk.models.describe(service)
        check(owned["runtime"]==args.expected_runtime and row["job_id"]==owned["job"],"unrelated model Job")
        if args.action=="stop":
            job=http.get(DASHBOARD+"/api/jobs/"+quote(owned["job"],safe=""),headers={"Authorization":"Bearer "+token},timeout=8)
            job.raise_for_status()
            identity=job.json()
            check(identity["submission_id"]==owned["job"] and identity["job_id"],"missing owned model Job ID")
            application=service+"-"+identity["job_id"]
            check(all(n==application for n,b in apps["applications"].items() if b.get("route_prefix")=="/"+service),
                  "route reassigned before stop")
            ack=sdk.models.stop(service,expected_job_id=owned["job"])
            deadline=time.monotonic()+300
            while time.monotonic()<deadline:
                remaining=get_apps(http,token)["applications"]
                stopped=sdk.models.describe(service)
                if (stopped["job_status"]=="STOPPED" and application not in remaining and
                        ray.available_resources().get("NPU")==free_if_ours_absent):
                    print(json.dumps(dict(ack=ack,stopped_job=owned["job"],application_absent=application,
                                          available_npu=free_if_ours_absent,protected_smoke=neighbor,
                                          smoke_response=smoke_generation(http) if neighbor else None)));return
                time.sleep(1)
            raise RuntimeError("model shutdown and release are not reconciled")
        check(row["ready"] and row["job_status"]=="RUNNING","owned model Job not Ready")
        job=http.get(DASHBOARD+"/api/jobs/"+quote(owned["job"],safe=""),headers={"Authorization":"Bearer "+token},timeout=8)
        job.raise_for_status();j=job.json()
        check(j["submission_id"]==owned["job"] and j["status"]=="RUNNING","model owner Job missing from private dashboard")
        outer=http.get("http://127.0.0.1:8265/api/jobs/"+quote(owned["job"],safe=""),timeout=8)
        check(outer.status_code==404,"model Job also present on outer control plane")
        application=service+"-"+j["job_id"]
        app=apps["applications"][application]
        check(app["status"]=="RUNNING" and app["route_prefix"]==urlsplit(endpoint).path,"Serve app/route differs from Job identity")
        catalog=http.get(endpoint+"/v1/models",timeout=8); catalog.raise_for_status()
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
                with http.post(endpoint+"/v1/chat/completions",json=prompt,timeout=None,stream=streaming) as res:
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
        check(len({r["replica"]["node_id"] for r in results.values()})==2 and ray.available_resources().get("NPU")==free_if_ours_absent-2,
              "expected separate whole-device model allocations")
        check(app["external_scaler_enabled"] is (args.profile=="three-mod") and
              not (app.get("deployed_app_config") or {}).get("autoscaling_policy") and
              all(not d["deployment_config"].get("autoscaling_config") for d in app["deployments"].values()),
              "autoscaling ownership differs from the requested profile")
        counters={"status":"DISABLED"}
        if args.profile=="three-mod":
            key=next(n for n in app["deployments"] if n in ("LLMServer:qwen-0.5b","LLMServer:qwen-0_5b"))
            rid=results["qwen-0.5b"]["replica"]["replica_id"]
            try:
                counter=serve.get_deployment_handle(key,app_name=application).prefix_cache_counters.remote(rid).result(timeout_s=15)
                check(counter["replica_id"]==rid and 0<=counter["hits"]<=counter["queries"],"invalid engine counters")
                counters={"status":"OBSERVED","readback":counter}
            except Exception as e:
                counters={"status":"UNSUPPORTED" if "UNSUPPORTED: replica-local vLLM prefix cache counters unavailable" in str(e)
                          else "READBACK_FAILED","exception":type(e).__name__}
        if args.action=="mod-lifecycle":
            from mod_lifecycle import exercise
            def observed_model():
                check(sdk.models.describe(service)["job_id"]==owned["job"] and sdk.models.describe(service)["ready"],
                      "model identity or readiness changed")
                response=http.post(endpoint+"/v1/chat/completions",json=dict(model="qwen-7b",max_tokens=8,temperature=0,
                    messages=[dict(role="user",content="Name one planet.")]),timeout=None)
                response.raise_for_status();answer=response.json()
                check(answer["model"]=="qwen-7b" and answer["choices"][0]["message"]["content"] and answer["usage"]["completion_tokens"]>0,
                      "model did not generate during Mod lifecycle")
                return dict(id=answer["id"],usage=answer["usage"],text=answer["choices"][0]["message"]["content"])
            def observed_job(identity):
                private=http.get(DASHBOARD+"/api/jobs/"+quote(identity,safe=""),headers={"Authorization":"Bearer "+token},timeout=8)
                other=http.get("http://127.0.0.1:8265/api/jobs/"+quote(identity,safe=""),timeout=8)
                private.raise_for_status();info=private.json()
                check(info["submission_id"]==identity and info["status"]=="RUNNING" and other.status_code==404,"wrong Mod cluster")
                return dict(private_http=private.status_code,outer_http=other.status_code,job_id=info["job_id"])
            deployments={m:next(n for n in app["deployments"] if n in ("LLMServer:"+m,"LLMServer:"+m.replace(".","_"))) for m in MODELS}
            action=exercise(args.role,sdk=sdk,scope=storage,model_job=owned["job"],application=application,deployments=deployments,
                            management=MGMT,dashboard=DASHBOARD,endpoint=endpoint,runtime_id=args.expected_runtime,smoke=neighbor,
                            ensure_secret=kv_key,save=seal,wait_model=observed_model,readback_jobs=observed_job)
            print(json.dumps(action));return
        print(json.dumps(dict(job=owned["job"],application=application,endpoint=endpoint,models=results,active_mods=[],
                              protected_smoke=neighbor,smoke_response=smoke_generation(http) if neighbor else None,
                              available_npu=free_if_ours_absent-2,profile=args.profile,external_scaler_enabled=app["external_scaler_enabled"],kv_counters=counters,
                              allocated_npu=2,outer_job_http=outer.status_code)))


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action",choices=["mod-lifecycle","handoff-check","preflight","retire-observer","start","status","stop"])
    cli.add_argument("--expected-runtime",required=True);cli.add_argument("--expected-generation",required=True)
    cli.add_argument("--binding-revision",help="new immutable service binding when the deployment configuration changes")
    cli.add_argument("--request-wheel-sha256")
    cli.add_argument("--engine-sampler",action="store_true",help="read the real per-process vLLM registry and export fresh Ray samples")
    cli.add_argument("--engine-geometry",action="store_true",help="capture initialized engine geometry for each actual replica identity")
    cli.add_argument("--request-metrics",action="store_true",help="export traffic-model vLLM metrics to its native Ray node exporter")
    cli.add_argument("--release",default="first",help="immutable deployment operation label")
    cli.add_argument("--previous-job",help="exact predecessor for a subsequent model deployment")
    cli.add_argument("--profile",choices=["dual","three-mod"],default="dual")
    cli.add_argument("--role",choices=["request","kv","instance"])
    cli.add_argument("--preserve-smoke",action="store_true")
    cli.add_argument("--expected-observer")
    cli.add_argument("--model-05",default=str(ASSETS/MODELS["qwen-0.5b"]))
    cli.add_argument("--model-7b",default=str(ASSETS/MODELS["qwen-7b"]))
    args=cli.parse_args()
    if args.action=="retire-observer":check(args.expected_observer,"exact observer Job ID required")
    manifest=globals().get("MODEL_ARTIFACTS") or read(Path(__file__).with_name("dual-artifacts.json"))
    command(args,manifest)


if __name__=="__main__":
    main()
