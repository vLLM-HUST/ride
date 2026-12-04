"""Deploy one Ray 2.60 LLMServer in the explicitly bound, dedicated 9460 cluster."""
import argparse
import hashlib
import json
import os
import sys
from pathlib import Path
import time

APP = "myc-ride-9460-qwen"
MODEL = "qwen-0.5b"
MODEL_SHA = "fdf756fa7fcbe7404d5c60e26bff1a0c8b8aa1f72ced49e7dd0210fe288fb7fe"
MODEL_DIR = Path("/data/shared_upload/myc-ride-prod-260-assets/Qwen2.5-0.5B-Instruct")
SCOPE = Path("/workspace/home/ride-production-260")
RECEIPTS = SCOPE / "serving"
CANDIDATE = Path(__file__).resolve().with_name("p6-candidate.json")
if CANDIDATE.exists():
    candidate_id = hashlib.sha256(CANDIDATE.read_bytes()).hexdigest()
    RECEIPTS = SCOPE / "p6-candidates" / candidate_id / "native"
    if Path(__file__).resolve().parent != RECEIPTS:
        raise ValueError("candidate source is outside its immutable release")
    APP = "myc-ride-9460-p6-" + candidate_id[:12]
PORT = 18671
DASHBOARD = "http://127.0.0.1:18675"


def check(condition, message):
    if not condition:
        raise ValueError(message)


def active_runtime(gcs=None):
    active=json.loads((SCOPE/"active.json").read_text())
    check(active["run"].startswith("ride-9460-private-") and active["dashboard"]==DASHBOARD
          and active["resource"]=="NPU" and active["owner_resource"]=="ride9460","unexpected private runtime")
    if gcs is not None:check(active["gcs"]==gcs,"active GCS differs")
    return active


def owner_receipt():
    active=active_runtime()
    return RECEIPTS/("owner-"+active["run"]+".json")


def event(label, value):
    print("RIDE_9460_" + label + " " + json.dumps(value, ensure_ascii=False, default=str), flush=True)


def dashboard():
    import requests
    token = os.getenv("RAY_AUTH_TOKEN")
    response = requests.get(DASHBOARD + "/api/serve/applications/", timeout=10,
                            headers={"Authorization":"Bearer "+token} if token else {})
    response.raise_for_status()
    return response.json()


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda:stream.read(4*1024*1024), b""):
            digest.update(block)
    return digest.hexdigest()


def model_config(resource, runtime, max_length=2048):
    # Native Serve bundles contain CPU for engine startup. The replica actor itself reserves
    # one NPU, whose device visibility is inherited by the vLLM multiprocessing worker.
    descriptor=json.loads(CANDIDATE.read_bytes()) if CANDIDATE.exists() else {}
    execution=descriptor.get("engine_profile",{}).get("engine_kwargs",{"enforce_eager":True})
    observed={"server_cls":descriptor["server_class"]} if descriptor.get("server_class") else {}
    return dict(ingress_deployment_config={"ray_actor_options":{"runtime_env":runtime}},llm_configs=[dict(**observed,runtime_env=runtime,log_engine_metrics=descriptor.get("log_engine_metrics",False),model_loading_config=dict(model_id=MODEL,model_source=str(MODEL_DIR)),
                placement_group_config={"bundles":[{"CPU":1}],"strategy":"STRICT_PACK"},
                deployment_config={"num_replicas":1,"ray_actor_options":{"num_cpus":1,"resources":{resource:1}}},
                engine_kwargs={**({"disable_log_stats":descriptor["disable_log_stats"]} if CANDIDATE.exists() else {}),"dtype":"float16","max_model_len":max_length,"max_num_seqs":8,
                               "gpu_memory_utilization":0.35,**execution,"tensor_parallel_size":1})])


def model_request(stream):
    import requests
    base = "http://127.0.0.1:"+str(PORT)+"/"+APP
    catalog = requests.get(base+"/v1/models", timeout=10)
    catalog.raise_for_status()
    check(MODEL in [m["id"] for m in catalog.json()["data"]], "model absent from catalog")
    rid = "myc-9460-"+str(time.time_ns())
    body = dict(model=MODEL, messages=[{"role":"user","content":"Which city is the capital of France? Answer in English."}],
                max_tokens=24, temperature=0, stream=stream)
    if stream:
        body["stream_options"] = {"include_usage":True}
    start = time.monotonic()
    with requests.post(base+"/v1/chat/completions", headers={"X-Request-ID":rid}, json=body, stream=stream, timeout=None) as res:
        res.raise_for_status()
        if stream:
            chunks, usage, done = [], None, False
            for line in res.iter_lines():
                if not line.startswith(b"data:"):
                    continue
                payload = line.partition(b":")[2].strip()
                if payload == b"[DONE]":
                    done = True
                    break
                item = json.loads(payload)
                if item.get("usage"):
                    usage = item["usage"]
                for choice in item.get("choices", []):
                    chunks.append(choice["delta"].get("content") or "")
            check(done and usage, "incomplete SSE response")
            output = "".join(chunks)
        else:
            data = res.json()
            output, usage = data["choices"][0]["message"]["content"], data["usage"]
        check(output.strip() and usage["completion_tokens"] > 0 and usage["prompt_tokens"] > 0, "no real tokens")
        event("RESPONSE", dict(id=rid, stream=stream, duration=time.monotonic()-start, output=output, usage=usage,
                              status=res.status_code, model=MODEL))


def serve_model(args):
    active_runtime(args.gcs)
    os.environ.update(RAY_ADDRESS=args.gcs,RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=(SCOPE/"management/ray.token").read_text().strip())
    source = SCOPE/"source"
    sys.path.insert(0, str(source))
    observer=None
    if CANDIDATE.exists() and json.loads(CANDIDATE.read_bytes()).get("server_class"):
        observer=RECEIPTS.parent/"packages"
        if not observer.is_dir():raise ValueError("no installed geometry observer")
        sys.path.insert(0,str(observer))
    from ray_serve_compat023 import install
    install()
    import ray
    from ray import serve
    from ray.serve.llm import LLMConfig, build_openai_app
    check(ray.__version__=="2.60.0" and str(Path(ray.__file__).resolve()).startswith(str(SCOPE)),
          "dedicated Ray 2.60 interpreter required")
    check(args.gcs.endswith(":18379"), "dedicated GCS required")
    path = ":".join([str(source), "/vllm-workspace/vllm", os.environ.get("PYTHONPATH", "")])
    env = {"PYTHONPATH":path,"HF_HUB_OFFLINE":"1","TRANSFORMERS_OFFLINE":"1"}
    if observer is not None:
        geometry=RECEIPTS.parent/"geometry"/active_runtime(args.gcs)["run"]/APP/"smoke"
        geometry.mkdir(parents=True,mode=0o700,exist_ok=True)
        check(not geometry.is_symlink() and geometry.stat().st_uid==os.getuid() and not geometry.stat().st_mode&0o077,"unowned geometry directory")
        env.update(RIDE_KV_GEOMETRY_DIR=str(geometry),PYTHONPATH=str(observer)+os.pathsep+path)
    ray.init(address=args.gcs, namespace=APP)
    check(ray.get_runtime_context().gcs_address == args.gcs, "wrong Ray cluster")
    state = {k:{"node":r["NodeID"],"resources":r["Resources"]} for k,r in enumerate(ray.nodes()) if r["Alive"]}
    check(len(state)==4 and all(r["resources"].get("NPU")==r["resources"].get("ride9460")==1 for r in state.values()), "dedicated four-node allocation mismatch")
    event("RAY", dict(version=ray.__version__, executable=ray.__file__, cluster=state,
                      owner_job=ray.get_runtime_context().get_job_id(), gcs=args.gcs))
    check(file_hash(MODEL_DIR/"model.safetensors")==MODEL_SHA, "model weights differ from official revision")
    event("WEIGHTS",dict(path=str(MODEL_DIR),sha256=MODEL_SHA))
    before=dashboard()
    check(not before.get("applications"), "Serve cluster already contains an application")
    # This cluster has a dedicated GCS, private dashboard credentials and dedicated ports.
    if before.get("http_options"):
        check(before["http_options"]["port"]==PORT,"different Serve HTTP endpoint already active")
    serve.start(proxy_location="HeadOnly",http_options={"host":"127.0.0.1","port":PORT,"request_timeout_s":-1})
    runtime = {"env_vars":dict(env,RAY_SERVE_VLLM023_COMPAT="1"),"worker_process_setup_hook":"ray_serve_compat023.install"}
    cfg = model_config("NPU",runtime)
    event("CONFIG",{k:v for k,v in cfg["llm_configs"][0].items() if k!="runtime_env"})
    cfg["llm_configs"]=[LLMConfig(**entry) for entry in cfg["llm_configs"]]
    serve.run(build_openai_app(cfg),name=APP,route_prefix="/"+APP)
    statuses = dashboard()["applications"][APP]
    check(statuses["status"]=="RUNNING", "application not RUNNING")
    owner = {"gcs":args.gcs,"app":APP,"deployed":statuses["last_deployed_time_s"],"job_id":ray.get_runtime_context().get_job_id(),"sha256":file_hash(Path(__file__))}
    with owner_receipt().open("x") as receipt:
        json.dump(owner,receipt)
    event("SERVE",{"route":statuses["route_prefix"],"status":statuses["status"],"deployments":{k:{"status":v["status"],"target_num_replicas":v.get("target_num_replicas"),"replicas":[{field:r.get(field) for field in ("replica_id","state","actor_id","node_id","node_ip","pid")} for r in v["replicas"]]} for k,v in statuses["deployments"].items()}})
    for chunked in (False,True):
        model_request(chunked)
    event("READY",{"app":APP,"endpoint":f"http://127.0.0.1:{PORT}/{APP}","job":ray.get_runtime_context().get_job_id()})
    while True:
        time.sleep(60)


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("action",choices=["deploy","probe"])
    parser.add_argument("--gcs",default=None)
    args=parser.parse_args()
    if args.action=="probe":
        for chunked in (False,True):model_request(chunked)
    else:
        args.gcs=args.gcs or active_runtime()["gcs"]
        serve_model(args)
