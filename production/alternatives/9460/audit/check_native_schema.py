"""Validate the additional native-autoscaling Qwen config against its installed Ray/vLLM schemas, without a Ray connection."""
import argparse
import ast
import json
from pathlib import Path
import sys


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("private_run");p.add_argument("study");a=p.parse_args()
    import re
    if not re.fullmatch(r"ride-9460-private-[a-f0-9]{12}",a.private_run) or not re.fullmatch(r"prod-[a-f0-9]{16}",a.study):
        raise ValueError("invalid scope")
    root=Path(__file__).resolve().parents[3]
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"control"))
    from operate import KUBE,BASE,invoke
    source=root/"serving/native_conflict.py"
    f,=[n for n in ast.parse(source.read_text()).body if isinstance(n,ast.FunctionDef) and n.name=="build"]
    code="from pathlib import Path\nfrom copy import deepcopy\nimport json,sys,contextlib,io\ndef check(v,m):\n if not v:raise ValueError(m)\n"+ast.unparse(f)+'''
generation,scope=sys.argv[1:]
base=Path("/workspace/home/ride-production-260")
config=(base/"mixed-study"/generation/scope/scope/"models.json")
small=build(json.loads(config.read_bytes()),"prod-readonly",(base/"models",Path("/data/shared_upload/myc-ride-prod-260-assets")))
with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
    from ray.serve.llm import LLMConfig
    from ray.serve.config import AutoscalingConfig
    from importlib.metadata import version
    import ray
    model=LLMConfig.model_validate(small["args"]["llm_configs"][0])
    policy=AutoscalingConfig.model_validate(model.deployment_config["autoscaling_config"])
print("RIDE_SCHEMA "+json.dumps(dict(run=generation,source_study=scope,ray=version("ray"),model=model.model_loading_config.model_id,
    external=small["external_scaler_enabled"],policy=policy.model_dump(),ray_initialized=ray.is_initialized())))
'''
    podlist=json.loads(invoke(KUBE+["get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)
    pod,=[r["metadata"]["name"] for r in podlist["items"] if r["status"]["phase"]=="Running"]
    raw=invoke(KUBE+["exec","-i",pod,"-c","ray-head","--","env","-u","RAY_ADDRESS","-u","RAY_AUTH_TOKEN","-u","RAY_API_SERVER_ADDRESS",
                    "PYTHONPATH="+BASE+"/source:/vllm-workspace/vllm","RAY_SERVE_VLLM023_COMPAT=1",BASE+"/venv/bin/python",
                    "-",a.private_run,a.study],code.encode())
    row,=[json.loads(line[len("RIDE_SCHEMA "):]) for line in raw.stdout.decode().splitlines() if line.startswith("RIDE_SCHEMA ")]
    if row["ray_initialized"] or row["external"] or (row["policy"]["min_replicas"],row["policy"]["max_replicas"])!=(1,2):
        raise ValueError("invalid schema check")
    print(json.dumps(row,indent=2))


if __name__=="__main__":main()
