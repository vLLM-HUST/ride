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
    wheels = sorted(w for w in source.glob("*.whl") if not w.name.startswith(("vllm_hust_","ride_control_plane-","ride_queue_")) or any(k in w.name for k in ("ride_control_plane-0.3.4+ridev01.3-","ride_queue_activation_example-0.1.0+","vllm_hust_thunderagent_controller-0.1.5+")))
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
        env.update(RIDE_INDEX='1',RIDE_RUN='paired-tm2',PYTHONPATH=str(lib), RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING="0",RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1",RAY_SERVE_ENABLE_HA_PROXY="0",RAY_USAGE_STATS_ENABLED="0", OMP_NUM_THREADS="1",TMPDIR=folder)
        subprocess.run([sys.executable,"-u","-c",code],check=True,env=env)

driver='"""Isolated paired open/close test on one fixed Serve model, no competing clients."""\nimport json, os, time, urllib.request\nfrom pathlib import Path\n\nimport httpx\nimport ray\nfrom ray import serve\nfrom ride.sdk.serve import build_application\n\nout=Path("/data/shared_upload/myc-ride-v01-4010838d/cancel-check01")\nout.mkdir(exist_ok=False)\nray.init(address="local",num_cpus=4,num_gpus=1,include_dashboard=False,object_store_memory=134217728,_temp_dir=os.environ["TMPDIR"]+"/r")\nbase="http://127.0.0.1:18781/model"\napp="ride-v01-cancel-check"\ndef counters():\n    with urllib.request.urlopen(base+"/metrics",timeout=4) as r:\n        lines=r.read().decode().splitlines()\n    return {l.rsplit(" ",1)[0]:float(l.rsplit(" ",1)[1]) for l in lines if l.startswith(("vllm:generation_tokens_total{","vllm:num_requests_running{","vllm:request_success_total{","vllm:num_requests_waiting{"))}\ntry:\n    serve.start(http_options={"host":"127.0.0.1","port":18781,"request_timeout_s":None})\n    cfg={"model_loading_config":{"model_id":"qwen","model_source":"/models/Qwen2.5-0.5B-Instruct"},"deployment_config":{"num_replicas":1},"engine_kwargs":{"distributed_executor_backend":"ray","enforce_eager":True,"max_model_len":1024,"num_gpu_blocks_override":96,"disable_log_stats":False},"log_engine_metrics":False}\n    serve.run(build_application({"provider":"request-throttling-model","options":cfg}),name=app,route_prefix="/model")\n    with (out/"effects.jsonl").open("x") as log, httpx.Client(timeout=None) as c:\n        for name,budget,close in [("full-before",128,False),("close",512,True),("full-after",128,False)]:\n            rid="ride-v01-diag-"+name\n            before=counters()\n            started=time.monotonic()\n            payload={"model":"qwen","messages":[{"role":"user","content":"Count integers in order without stopping."}],"ignore_eos":True,"max_tokens":budget,"stream":True,"stream_options":{"include_usage":True}}\n            chunks=[]\n            with c.stream("POST",base+"/v1/chat/completions",headers={"x-request-id":rid},json=payload) as response:\n                response.raise_for_status()\n                for line in response.iter_lines():\n                    if line.startswith("data:"):\n                        chunks.append(line)\n                        if close and line!="data: [DONE]" and any(ch["delta"].get("content") for ch in json.loads(line[5:])["choices"]):break\n            end=time.monotonic()\n            samples=[]\n            for _ in range(12):\n                samples.append(counters())\n                time.sleep(1)\n            log.write(json.dumps(dict(request_id=rid,budget=budget,close=close,before=before,after=samples,elapsed=end-started,events=chunks))+"\\n")\n            log.flush()\n            print("CANCEL_DIAGNOSTIC",name,len(chunks),end-started,flush=True)\nfinally:\n    serve.delete(app)\n    ray.shutdown()\n'
ray.init(address="auto")
ray.get(ray.remote(num_cpus=4,num_gpus=1,max_retries=0,resources={'node:10.72.0.168':0.001})(run).remote(driver))
