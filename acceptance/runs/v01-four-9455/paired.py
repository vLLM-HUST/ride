"""Single physical A6000, fixed model, open-loop three-turn workload and cold engine per arm."""
import hashlib,json,os,signal,subprocess,sys,threading,time,urllib.request
from pathlib import Path
import ray
from ray import serve
from ray.serve.llm import build_openai_app
from ride.sdk.serve import build_application
root=Path("/data/shared_upload/myc-ride-v01-4010838d")
out=root/os.environ["RIDE_RUN"]
out.mkdir(exist_ok=False)
manifest=json.loads((root/"study-frozen.json").read_text())
idx=int(os.environ["RIDE_INDEX"])
seed=manifest["seeds"][idx]
def read(url,timeout=4):
    with urllib.request.urlopen(url,timeout=timeout) as r:return r.read()
def metrics(url):
    lines=read(url+"/metrics").decode().splitlines()
    return [l for l in lines if l.startswith(("vllm:prefix_cache_queries_total{","vllm:prefix_cache_hits_total{","vllm:num_preemptions_total{","vllm:request_success_total{","vllm:cache_config_info{","vllm:kv_cache_usage_perc{","vllm:num_requests_running{","vllm:num_requests_waiting{","vllm:prompt_tokens_total{","vllm:generation_tokens_total{"))]
def save(path,value):
    path.write_text(json.dumps(value,ensure_ascii=False,indent=2))
def cancelled(base,backend):
    import httpx
    def abort_count(rows):
        return sum(float(l.split()[-1]) for l in rows if l.startswith("vllm:request_success_total{") and 'finished_reason="abort"' in l)
    before=metrics(backend)
    rid="ride-v01-cancel-"+str(seed)
    with httpx.Client(timeout=None) as client:
        with client.stream("POST",base+"/v1/chat/completions",headers={"x-request-id":rid},json={"model":"qwen","messages":[{"role":"user","content":"Count integers in sequence."}],"max_tokens":512,"ignore_eos":True,"stream":True}) as response:
            response.raise_for_status()
            for l in response.iter_lines():
                if l.startswith("data: {") and any(c["delta"].get("content") for c in json.loads(l[6:]).get("choices",[])): break
            else:raise RuntimeError("Stream did not produce a token")
    for _ in range(40):
        after=metrics(backend)
        if abort_count(after)>abort_count(before):break
        time.sleep(.5)
    save(out/"cancel.json",dict(request_id=rid,first_event=l,abort_before=abort_count(before),abort_after=abort_count(after),after=after))
def run():
    info=ray.init(address="local",num_cpus=4,num_gpus=1,include_dashboard=False,object_store_memory=134217728,_temp_dir=os.environ["TMPDIR"]+"/r")
    origin="http://127.0.0.1:18781"
    native_origin="http://127.0.0.1:18782"
    model_path="/models/Qwen2.5-0.5B-Instruct"
    serve.start(http_options={"host":"127.0.0.1","port":18781,"request_timeout_s":None})
    cfg={"model_loading_config":{"model_id":"qwen","model_source":model_path},"deployment_config":{"num_replicas":1},"engine_kwargs":{"distributed_executor_backend":"ray","enforce_eager":True,"max_model_len":1024,"enable_prefix_caching":True,"disable_log_stats":False,"num_gpu_blocks_override":96},"log_engine_metrics":False}
    for arm in manifest["order"][idx]:
        ad=out/arm
        ad.mkdir()
        process=None
        names=[]
        base=origin+"/model"
        backend=base
        try:
            if arm=="native":
                base=backend=native_origin
                cmd=[sys.executable,"-m","vllm.entrypoints.openai.api_server","--host","127.0.0.1","--port","18782","--model",model_path,"--served-model-name","qwen","--max-model-len","1024","--num-gpu-blocks-override","96","--enforce-eager","--enable-prefix-caching","--distributed-executor-backend","ray"]
                save(ad/"argv.json",cmd)
                env=dict(os.environ,RAY_ADDRESS=info.address_info["gcs_address"])
                with (ad/"server.log").open("w") as log:process=subprocess.Popen(cmd,env=env,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
                for _ in range(240):
                    if process.poll() is not None:raise RuntimeError("Native exited: "+(ad/"server.log").read_text(errors="replace")[-700:])
                    try:read(base+"/v1/models");break
                    except OSError:time.sleep(1)
                else:raise TimeoutError("Native startup")
            else:
                model=build_openai_app({"llm_configs":[cfg]}) if arm=="ray-default" else build_application({"provider":"request-throttling-model","options":cfg})
                names.append("ride-v01-study-model")
                serve.run(model,name=names[-1],route_prefix="/model")
                if arm=="controller":
                    names.append("ride-v01-study-controller")
                    serve.run(build_application({"provider":"request-throttling","options":{"backends":[backend]}}),name=names[-1],route_prefix="/throttle")
                    base=origin+"/throttle"
            save(ad/"catalog.json",json.loads(read(base+"/v1/models")))
            for count in [4,12]:
                trace=f"trace-{seed}-{count}.jsonl"
                trace_sha=manifest["trace_hashes"][trace]
                td=ad/str(count)
                stop=threading.Event()
                def sample():
                    with (ad/(str(count)+"-metrics.jsonl")).open("w") as f:
                        while not stop.is_set():
                            row={"unix":time.time()}
                            try:row["engine"]=metrics(backend)
                            except OSError as e:row["error"]=str(e)
                            if arm=="controller":
                                try:row["health"]=json.loads(read(base+"/health"))
                                except OSError as e:row["health_error"]=str(e)
                            f.write(json.dumps(row)+"\n");f.flush()
                            stop.wait(.3)
                observer=threading.Thread(target=sample,daemon=True);observer.start()
                try:
                    proc=subprocess.run([sys.executable,str(root/"programs_paired.py"),"calibrate","--frozen-trace-sha256",trace_sha,"--trace",str(root/trace),"--out",str(td),"--base-url",base,"--tokenizer",model_path,"--model","qwen","--arrival","5","--drain","180","--deadline","45"]+(["--release-programs"] if arm=="controller" else []),capture_output=True,text=True)
                    (ad/(str(count)+"-client.log")).write_text(proc.stdout+proc.stderr)
                    print("BATCH",seed,arm,count,proc.returncode,proc.stdout[-200:],flush=True)
                    proc.check_returncode()
                finally:stop.set();observer.join(12)
            if arm=="model":
                cancelled(base,backend)
                cap=json.loads(read(backend+"/openapi.json"))["paths"]
                save(out/"kv-api.json",{"routes":sorted(cap),"native_copy":"UNSUPPORTED","native_prewarm":"UNSUPPORTED"})
        except Exception as e:
            save(ad/"failure.json",{"type":type(e).__name__,"message":str(e)[:900]})
            print("ARM_ERROR",seed,arm,type(e).__name__,str(e)[:300],flush=True)
        finally:
            for n in reversed(names):
                if n in serve.status().applications:serve.delete(n)
            if process and process.poll() is None:
                os.killpg(process.pid,signal.SIGTERM)
                try:process.wait(45)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid,signal.SIGKILL);process.wait()
            print("ARM_TERMINAL",seed,arm,flush=True)
    ray.shutdown()
run()
