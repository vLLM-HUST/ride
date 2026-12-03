"""Exercise the installed RIDE model and request-throttling providers on real weights."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import urllib.request
import ray
from ray import serve
from ride.sdk.serve import build_application

root=Path("/data/shared_upload/myc-ride-v01-4010838d")
out=root/os.environ["RIDE_RUN"]
out.mkdir(exist_ok=False)
model_path="/models/Qwen2.5-0.5B-Instruct"
ray.init(address="local",num_cpus=4,num_gpus=1,include_dashboard=False,object_store_memory=134217728,_temp_dir=os.environ["TMPDIR"]+"/r")
base="http://127.0.0.1:18681"
backend=base+"/ride-v01-model"
controller=base+"/ride-v01-throttle"
def raw(url):
    with urllib.request.urlopen(url,timeout=8) as response:return response.read()
def save(name,data):
    (out/name).write_bytes(data)
    print("ARTIFACT",name,len(data),hashlib.sha256(data).hexdigest(),flush=True)
try:
    serve.start(http_options={"host":"127.0.0.1","port":18681,"request_timeout_s":None})
    config={"model_loading_config":{"model_id":"qwen","model_source":model_path},"deployment_config":{"num_replicas":1},"engine_kwargs":{"distributed_executor_backend":"ray","enforce_eager":True,"enable_prefix_caching":True,"disable_log_stats":False,"max_model_len":1024,"num_gpu_blocks_override":96},"log_engine_metrics":False}
    save("model-config.json",json.dumps(config,indent=2).encode())
    serve.run(build_application({"provider":"request-throttling-model","options":config}),name="ride-v01-model",route_prefix="/ride-v01-model")
    save("models.json",raw(backend+"/v1/models"))
    trace=out/"trace.jsonl"
    subprocess.run([sys.executable,str(root/"programs_release.py"),"trace","--trace",str(trace),"--seed","42","--count","12","--rate","8","--rounds","3","--prompt","384","--growth","64","--output","32","--act","0","0.25","1"],check=True)
    print("CALIBRATION_TRACE",hashlib.sha256(trace.read_bytes()).hexdigest(),flush=True)
    for arm,url in [("model",backend),("controller",controller)]:
        if arm=="controller":
            serve.delete("ride-v01-model")
            serve.run(build_application({"provider":"request-throttling-model","options":config}),name="ride-v01-model",route_prefix="/ride-v01-model")
            serve.run(build_application({"provider":"request-throttling","options":{"backends":[backend],"max_ongoing_requests":256}}),name="ride-v01-throttle",route_prefix="/ride-v01-throttle")
            save("migration-identity.json",raw(controller+"/migration-identity"))
        save(arm+"-before.prom",raw(backend+"/metrics"))
        import threading,time
        stop=threading.Event()
        def observe():
            with (out/(arm+"-samples.jsonl")).open("x") as f:
                while not stop.is_set():
                    row={"unix":time.time()}
                    try:
                        lines=raw(backend+"/metrics").decode().splitlines()
                        row["metrics"]=[line for line in lines if line.startswith(("vllm:kv_cache_usage_perc{","vllm:prefix_cache_hits_total{","vllm:prefix_cache_queries_total{","vllm:num_preemptions_total{","vllm:num_requests_waiting{","vllm:num_requests_running{"))]
                        if arm=="controller":row["health"]=json.loads(raw(controller+"/health"))
                    except Exception as e:row["error"]=str(e)
                    f.write(json.dumps(row)+"\n");f.flush();stop.wait(.25)
        observer=threading.Thread(target=observe,daemon=True);observer.start()
        subprocess.run([sys.executable,str(root/"programs_release.py"),"calibrate","--trace",str(trace),"--out",str(out/arm),"--base-url",url,"--model","qwen","--tokenizer",model_path,"--arrival","5","--drain","180","--deadline","45"]+(["--release-programs"] if arm=="controller" else []),check=True)
        stop.set();observer.join(12)
        save(arm+"-after.prom",raw(backend+"/metrics"))
        print("OUTCOMES",arm,(out/arm/"programs.jsonl").read_text(),flush=True)
        if arm=="controller":save("programs-state.json",raw(controller+"/programs"))
finally:
    for name in ["ride-v01-throttle","ride-v01-model"]:
        if name in serve.status().applications:serve.delete(name)
    print("APPLICATIONS_AFTER_CLEANUP",list(serve.status().applications),flush=True)
    ray.shutdown()
