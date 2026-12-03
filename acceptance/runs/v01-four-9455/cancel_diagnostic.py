"""Isolated paired open/close test on one fixed Serve model, no competing clients."""
import json, os, time, urllib.request
from pathlib import Path

import httpx
import ray
from ray import serve
from ride.sdk.serve import build_application

out=Path("/data/shared_upload/myc-ride-v01-4010838d/cancel-check01")
out.mkdir(exist_ok=False)
ray.init(address="local",num_cpus=4,num_gpus=1,include_dashboard=False,object_store_memory=134217728,_temp_dir=os.environ["TMPDIR"]+"/r")
base="http://127.0.0.1:18781/model"
app="ride-v01-cancel-check"
def counters():
    with urllib.request.urlopen(base+"/metrics",timeout=4) as r:
        lines=r.read().decode().splitlines()
    return {l.rsplit(" ",1)[0]:float(l.rsplit(" ",1)[1]) for l in lines if l.startswith(("vllm:generation_tokens_total{","vllm:num_requests_running{","vllm:request_success_total{","vllm:num_requests_waiting{"))}
try:
    serve.start(http_options={"host":"127.0.0.1","port":18781,"request_timeout_s":None})
    cfg={"model_loading_config":{"model_id":"qwen","model_source":"/models/Qwen2.5-0.5B-Instruct"},"deployment_config":{"num_replicas":1},"engine_kwargs":{"distributed_executor_backend":"ray","enforce_eager":True,"max_model_len":1024,"num_gpu_blocks_override":96,"disable_log_stats":False},"log_engine_metrics":False}
    serve.run(build_application({"provider":"request-throttling-model","options":cfg}),name=app,route_prefix="/model")
    with (out/"effects.jsonl").open("x") as log, httpx.Client(timeout=None) as c:
        for name,budget,close in [("full-before",128,False),("close",512,True),("full-after",128,False)]:
            rid="ride-v01-diag-"+name
            before=counters()
            started=time.monotonic()
            payload={"model":"qwen","messages":[{"role":"user","content":"Count integers in order without stopping."}],"ignore_eos":True,"max_tokens":budget,"stream":True,"stream_options":{"include_usage":True}}
            chunks=[]
            with c.stream("POST",base+"/v1/chat/completions",headers={"x-request-id":rid},json=payload) as response:
                response.raise_for_status()
                for line in response.iter_lines():
                    if line.startswith("data:"):
                        chunks.append(line)
                        if close and line!="data: [DONE]" and any(ch["delta"].get("content") for ch in json.loads(line[5:])["choices"]):break
            end=time.monotonic()
            samples=[]
            for _ in range(12):
                samples.append(counters())
                time.sleep(1)
            log.write(json.dumps(dict(request_id=rid,budget=budget,close=close,before=before,after=samples,elapsed=end-started,events=chunks))+"\n")
            log.flush()
            print("CANCEL_DIAGNOSTIC",name,len(chunks),end-started,flush=True)
finally:
    serve.delete(app)
    ray.shutdown()
