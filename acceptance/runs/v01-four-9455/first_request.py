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
    wheels = sorted(source.glob("*.whl"))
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
        env.update(PYTHONPATH=str(lib), RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING="0",RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1",RAY_SERVE_ENABLE_HA_PROXY="0",RAY_USAGE_STATS_ENABLED="0", OMP_NUM_THREADS="1",TMPDIR=folder)
        subprocess.run([sys.executable,"-u","-c",code],check=True,env=env)

driver = """
import json,os,urllib.request,ray
from ray import serve
from ray.serve.llm import build_openai_app
assert ray.__version__=='2.60.0'
ray.init(address='local',num_cpus=4,num_gpus=1,include_dashboard=False,object_store_memory=134217728,_temp_dir=os.environ['TMPDIR']+'/r')
print('INNER',ray.__version__,ray.cluster_resources(),flush=True)
try:
    serve.start(http_options={'host':'127.0.0.1','port':18671,'request_timeout_s':None})
    config={'model_loading_config':{'model_id':'qwen-0.5b','model_source':'/models/Qwen2.5-0.5B-Instruct'},'engine_kwargs':{'enforce_eager':True,'max_model_len':1024,'num_gpu_blocks_override':96,'distributed_executor_backend':'ray'},'deployment_config':{'num_replicas':1}}
    serve.run(build_openai_app({'llm_configs':[config]}),name='ride-v01-first',route_prefix='/ride-v01-first')
    payload={'model':'qwen-0.5b','messages':[{'role':'user','content':'Name a color in English.'}],'temperature':0,'max_tokens':12}
    req=urllib.request.Request('http://127.0.0.1:18671/ride-v01-first/v1/chat/completions',json.dumps(payload).encode(),{'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=None) as response:
        result=json.load(response)
    print('REAL_CHAT',json.dumps(result),flush=True)
    assert result['usage']['completion_tokens']>0 and result['choices'][0]['message']['content'].strip()
finally:
    serve.delete('ride-v01-first')
    ray.shutdown()
"""
ray.init(address="auto")
ray.get(ray.remote(num_cpus=3,num_gpus=1,max_retries=0)(run).remote(driver))
