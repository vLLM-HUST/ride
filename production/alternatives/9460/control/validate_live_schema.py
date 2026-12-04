"""Use the actual 9460 installed schemas without connecting to Ray or starting a model."""
import json
import sys
from operate import BASE,KUBE,ROOT,invoke


def main():
    from dual_models import ASSETS,MODELS,configuration
    config=configuration({m:ASSETS/dirname for m,dirname in MODELS.items()})
    pods=json.loads(invoke(KUBE+["get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"]).stdout)
    head,=[p["metadata"]["name"] for p in pods["items"] if p["metadata"]["labels"].get("ray.io/node-type")=="head"
           and not p["metadata"].get("deletionTimestamp") and p["status"]["phase"]=="Running"]
    code="""import contextlib,hashlib,importlib.metadata as md,io,json,sys
# Suppress incidental startup logs; only export the explicitly selected schema fields.
with contextlib.redirect_stderr(io.StringIO()),contextlib.redirect_stdout(io.StringIO()):
    from ray.serve.llm import LLMConfig
    import ray
    rows=[LLMConfig.model_validate(r) for r in json.load(sys.stdin)['args']['llm_configs']]
    observed=[dict(model=r.model_id, options=r.deployment_config, placement=r.placement_group_config) for r in rows]
assert len(observed)==2 and not ray.is_initialized()
assert all(r['options']['ray_actor_options']['resources']['NPU']==1 for r in observed)
print(json.dumps(dict(schema='installed-LLMConfig',versions={n:md.version(n) for n in ['ride-control-plane','ray','vllm','vllm-ascend','fastapi','starlette']},ray_initialized=False,models=observed)))
"""
    command=KUBE+["exec","-i",head,"-c","ray-head","--","env","-u","RAY_AUTH_TOKEN","-u","RAY_ADDRESS",
                   "-u","RAY_API_SERVER_ADDRESS","PYTHONPATH="+BASE+"/source:/vllm-workspace/vllm",
                   "RAY_SERVE_VLLM023_COMPAT=1",BASE+"/venv/bin/python","-c",code]
    try:
        result=invoke(command,json.dumps(config).encode())
    except Exception as e:
        # The read-only probe has no request data or credentials to export from its worker logs.
        raise SystemExit("9460 schema validation failed: "+type(e).__name__+"; "+
                         (e.stderr.decode(errors="replace").splitlines()[-2] if getattr(e,"stderr",None) else "no details"))
    print(result.stdout.decode().strip())


if __name__=="__main__":
    main()
