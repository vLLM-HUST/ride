"""Real one-GPU Ray Serve LLM probe on an exclusively reserved worker."""
import json
import os
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

import ray

def run(code):
    import hashlib
    import socket
    from pathlib import Path
    source = Path("/data/shared_upload/myc-ride-v01-4010838d")
    wheels = sorted(w for w in source.glob("*.whl") if not w.name.startswith("ride_control_plane-") or "+ridev01.2-" in w.name)
    print("WORKER",socket.gethostname(),os.environ.get("CUDA_VISIBLE_DEVICES"),len(wheels),flush=True)
    if not (source/"ingress.py").exists():
        raise RuntimeError("Pinned wheel bundle unavailable on worker")
    with tempfile.TemporaryDirectory(prefix="ride-rc-") as folder:
        lib = Path(folder)/"site"
        for wheel in wheels:
            with zipfile.ZipFile(wheel) as archive:
                for info in archive.infolist():
                    path=Path(archive.extract(info,lib))
                    if info.external_attr >> 16 & 0o111:
                        path.chmod(info.external_attr >> 16 & 0o777)
        patch=(source/"ingress.py").read_bytes()
        assert hashlib.sha256(patch).hexdigest()=="dc4f40398b565c7af98c82f8a41c3ad3c58b310730a6c8b0c776b2ea62472a10"
        (lib/"ray/llm/_internal/serve/core/ingress/ingress.py").write_bytes(patch)
        env={k:v for k,v in os.environ.items() if not k.startswith("RAY_")}
        env.update(RIDE_RUN="calibration-a3",PYTHONPATH=str(lib), RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING="0",RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1",RAY_SERVE_ENABLE_HA_PROXY="0",RAY_USAGE_STATS_ENABLED="0", OMP_NUM_THREADS="1",TMPDIR=folder)
        subprocess.run([sys.executable,"-u","-c",code],check=True,env=env)

driver='"""Exercise the installed RIDE model and request-throttling providers on real weights."""\nimport hashlib\nimport json\nimport os\nfrom pathlib import Path\nimport subprocess\nimport sys\nimport urllib.request\nimport ray\nfrom ray import serve\nfrom ride.sdk.serve import build_application\n\nroot=Path("/data/shared_upload/myc-ride-v01-4010838d")\nout=root/os.environ["RIDE_RUN"]\nout.mkdir(exist_ok=False)\nmodel_path="/models/Qwen2.5-0.5B-Instruct"\nray.init(address="local",num_cpus=4,num_gpus=1,include_dashboard=False,object_store_memory=134217728,_temp_dir=os.environ["TMPDIR"]+"/r")\nbase="http://127.0.0.1:18681"\nbackend=base+"/ride-v01-model"\ncontroller=base+"/ride-v01-throttle"\ndef raw(url):\n    with urllib.request.urlopen(url,timeout=8) as response:return response.read()\ndef save(name,data):\n    (out/name).write_bytes(data)\n    print("ARTIFACT",name,len(data),hashlib.sha256(data).hexdigest(),flush=True)\ntry:\n    serve.start(http_options={"host":"127.0.0.1","port":18681,"request_timeout_s":None})\n    config={"model_loading_config":{"model_id":"qwen","model_source":model_path},"deployment_config":{"num_replicas":1},"engine_kwargs":{"distributed_executor_backend":"ray","enforce_eager":True,"enable_prefix_caching":True,"disable_log_stats":False,"max_model_len":1024,"num_gpu_blocks_override":96},"log_engine_metrics":False}\n    save("model-config.json",json.dumps(config,indent=2).encode())\n    serve.run(build_application({"provider":"request-throttling-model","options":config}),name="ride-v01-model",route_prefix="/ride-v01-model")\n    save("models.json",raw(backend+"/v1/models"))\n    trace=out/"trace.jsonl"\n    subprocess.run([sys.executable,str(root/"programs_release.py"),"trace","--trace",str(trace),"--seed","42","--count","12","--rate","8","--rounds","3","--prompt","384","--growth","64","--output","32","--act","0","0.25","1"],check=True)\n    print("CALIBRATION_TRACE",hashlib.sha256(trace.read_bytes()).hexdigest(),flush=True)\n    for arm,url in [("model",backend),("controller",controller)]:\n        if arm=="controller":\n            serve.delete("ride-v01-model")\n            serve.run(build_application({"provider":"request-throttling-model\',"options":config}),name="ride-v01-model",route_prefix="/ride-v01-model")\n            serve.run(build_application({"provider":"request-throttling","options":{"backends":[backend],"max_ongoing_requests":256}}),name="ride-v01-throttle",route_prefix="/ride-v01-throttle")\n            save("migration-identity.json",raw(controller+"/migration-identity"))\n        save(arm+"-before.prom",raw(backend+"/metrics"))\n        import threading,time\n        stop=threading.Event()\n        def observe():\n            with (out/(arm+"-samples.jsonl")).open("x") as f:\n                while not stop.is_set():\n                    row={"unix":time.time()}\n                    try:\n                        lines=raw(backend+"/metrics").decode().splitlines()\n                        row["metrics"]=[line for line in lines if line.startswith(("vllm:kv_cache_usage_perc{","vllm:prefix_cache_hits_total{","vllm:prefix_cache_queries_total{","vllm:num_preemptions_total{","vllm:num_requests_waiting{","vllm:num_requests_running{"))]\n                        if arm=="controller":row["health"]=json.loads(raw(controller+"/health"))\n                    except Exception as e:row["error"]=str(e)\n                    f.write(json.dumps(row)+"\\n");f.flush();stop.wait(.25)\n        observer=threading.Thread(target=observe,daemon=True);observer.start()\n        subprocess.run([sys.executable,str(root/"programs_release.py"),"calibrate","--trace",str(trace),"--out",str(out/arm),"--base-url",url,"--model","qwen","--tokenizer",model_path,"--arrival","5","--drain","180","--deadline","45"]+(["--release-programs"] if arm=="controller" else []),check=True)\n        stop.set();observer.join(12)\n        save(arm+"-after.prom",raw(backend+"/metrics"))\n        print("OUTCOMES",arm,(out/arm/"programs.jsonl").read_text(),flush=True)\n        if arm=="controller":save("programs-state.json",raw(controller+"/programs"))\nfinally:\n    for name in ["ride-v01-throttle","ride-v01-model"]:\n        if name in serve.status().applications:serve.delete(name)\n    print("APPLICATIONS_AFTER_CLEANUP",list(serve.status().applications),flush=True)\n    ray.shutdown()\n'
ray.init(address="auto")
ray.get(ray.remote(num_cpus=4,num_gpus=1,max_retries=0,resources={"node:10.72.0.168":0.001})(run).remote(driver))
