"""Use the actual 9460 installed schemas without connecting to Ray or starting a model."""
import json
from pathlib import Path
import sys
from operate import BASE,KUBE,ROOT,invoke


def main():
    from dual_models import ASSETS,MODELS,configuration
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument("--profile",choices=["dual","three-mod"],default="dual")
    profile=parser.parse_args().profile
    config=configuration({m:ASSETS/dirname for m,dirname in MODELS.items()},profile,Path(BASE)/"scope-illustration/kv-writer.token")
    pods=json.loads(invoke(KUBE+["get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"]).stdout)
    head,=[p["metadata"]["name"] for p in pods["items"] if p["metadata"]["labels"].get("ray.io/node-type")=="head"
           and not p["metadata"].get("deletionTimestamp") and p["status"]["phase"]=="Running"]
    code="""import contextlib,hashlib,importlib.metadata as md,io,json,sys
# Suppress incidental startup logs; only export the explicitly selected schema fields.
with contextlib.redirect_stderr(io.StringIO()),contextlib.redirect_stdout(io.StringIO()):
    from ray.serve.llm import LLMConfig
    import ray
    data=json.load(sys.stdin)
    rows=[LLMConfig.model_validate(r) for r in data['args']['llm_configs']]
    if data['external_scaler_enabled']:
        from ride_serve_kv.guarded_server import LLMServer
        assert rows[0].server_cls is LLMServer and rows[1].server_cls is None
        assert "RIDE_KV_RESET_TOKEN_FILE" in rows[0].runtime_env["env_vars"]
        assert "RIDE_KV_RESET_TOKEN_FILE" not in rows[1].runtime_env["env_vars"]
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
