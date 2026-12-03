"""Three actual runtime paths inside the authenticated 2.60 single-GPU profile."""
from contextlib import contextmanager
import asyncio, hashlib, json, os, signal, subprocess, sys, time, urllib.request

@contextmanager
def measured_application(arm, dest, management, api, wait, address):
    from ray import serve
    from ray.serve.llm import build_openai_app
    model_path="/models/Qwen2.5-0.5B-Instruct"
    cfg={"model_loading_config":{"model_id":"qwen","model_source":model_path},"deployment_config":{"num_replicas":1},"engine_kwargs":{"distributed_executor_backend":"ray","enforce_eager":True,"max_model_len":1024,"enable_prefix_caching":True,"disable_log_stats":False,"num_gpu_blocks_override":96},"log_engine_metrics":False}
    name="ride-v01-mb0-model"
    url="http://127.0.0.1:18671/"+name
    process=None
    job=None
    try:
        if arm=="ray-default":
            serve.run(build_openai_app({"llm_configs":[cfg]}),name=name,route_prefix="/"+name)
        elif arm=="model":
            path=dest/"configuration.json"
            path.write_text(json.dumps({"id":name,"endpoint":url,"args":{"llm_configs":[cfg]}}))
            spec=dict(id=name,type="ray-serve-llm",endpoint=url,configuration=str(path),configuration_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),model="qwen",num_cpus=0)
            job=management.models.start(name,spec,operation_id="start-model",expected_job_id=None)["job_id"]
            def model_ready():
                if api.get_job_status(job).is_terminal():raise RuntimeError("model Job failed: "+str(api.get_job_status(job)))
                return management.models.describe(name).get("ready") is True
            wait(model_ready,450)
            (dest/"identity.json").write_text(json.dumps(management.models.describe(name)))
        elif arm=="native":
            url="http://127.0.0.1:18782"
            cmd=[sys.executable,"-m","vllm.entrypoints.openai.api_server","--host","127.0.0.1","--port","18782","--model",model_path,"--served-model-name","qwen","--max-model-len","1024","--num-gpu-blocks-override","96","--enforce-eager","--enable-prefix-caching","--distributed-executor-backend","ray"]
            (dest/"argv.json").write_text(json.dumps(cmd))
            with (dest/"server.log").open("w") as log:
                process=subprocess.Popen(cmd,env=dict(os.environ,RAY_ADDRESS=address),stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
        else:raise ValueError(arm)
        def ready():
            if process and process.poll() is not None:raise RuntimeError("native vLLM exited")
            try:
                with urllib.request.urlopen(url+"/v1/models",timeout=3) as response:
                    catalog=json.load(response)
                    return any(m["id"]=="qwen" for m in catalog["data"])
            except OSError:return False
        wait(ready,300)
        yield url
    finally:
        if job:
            management.models.stop(name,expected_job_id=job)
            wait(lambda:api.get_job_status(job).is_terminal(),120)
            for owned in serve.status().applications:
                if owned.startswith(name+"-"):serve.delete(owned)
        if arm=="ray-default" and name in serve.status().applications:serve.delete(name)
        if process and process.poll() is None:
            os.killpg(process.pid,signal.SIGTERM)
            try:process.wait(45)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid,signal.SIGKILL)
                process.wait()


def exercise(run,management,api,wait):
    for arm in PLAN["arms"]:
        dest=run/arm
        dest.mkdir()
        with measured_application(arm,dest,management,api,wait,(run/"head").read_text()) as base:
            for variant,config in PLAN["traces"].items():
                trace=run/(variant+".json")
                trace.write_text(json.dumps(config,indent=2))
                asyncio.run(replay(base,"/models/Qwen2.5-0.5B-Instruct",trace,dest/variant))
        print("MB0_ARM_TERMINAL",arm,flush=True)
