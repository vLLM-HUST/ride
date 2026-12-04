"""Build an evidence binding from the selected model files, live nodes and verified release receipt."""
import argparse
import hashlib
import json
import os
from pathlib import Path

from measure import check, read, scoped, write


def hash_paths(paths):
    table={}
    for path in sorted(paths):
        h=hashlib.sha256()
        with path.open("rb") as f:
            while block:=f.read(4*1024*1024):h.update(block)
        table[path.name]=h.hexdigest()
    check(bool(table),"empty artifact set")
    return table


def object_hash(value):
    return hashlib.sha256(json.dumps(value,separators=(",",":"),sort_keys=True).encode()).hexdigest()


def live(root,scope):
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    from ride.sdk import RideClient
    ready=read(scope/"ready.json")
    check(scope.name==ready["run"] and set(ready["models"])=={"qwen-0.5b"},"requires a single-model measurement profile")
    gcs=read(scope/"head.json")
    ray.init(address=gcs,ignore_reinit_error=True,logging_level="ERROR")
    check(ray.get_runtime_context().gcs_address==gcs,"unexpected GCS")
    @ray.remote(num_cpus=0,max_retries=0)
    def inventory():
        import subprocess
        result=subprocess.check_output(["nvidia-smi","--query-gpu=uuid,name","--format=csv,noheader"],text=True)
        lines=result.strip().splitlines()
        if len(lines)!=1:raise ValueError("requires one physical experiment device per node")
        uuid,device=lines[0].split(",",1)
        if "RTX A6000" not in device:raise ValueError("unsupported GPU")
        return {"device":device.strip(),"uuid":uuid,"node":ray.get_runtime_context().get_node_id()}
    profile=os.getenv("RIDE_HARDWARE_PROFILE","9455-a6000")
    if profile=="9460-ascend":
        from ascend import inventory as npu_inventory
        hardware=npu_inventory(ray,scope,ready["application"])
    else:
        check(profile=="9455-a6000","unknown hardware profile")
        nodes=[n["NodeID"] for n in ray.nodes() if n["Alive"] and n["Resources"].get("GPU")==1]
        check(len(nodes)==4,"four nodes required")
        gpu=ray.get([inventory.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n,False)).remote() for n in nodes],timeout=30)
        check({r["node"] for r in gpu}==set(nodes) and len({r["uuid"] for r in gpu})==4,"device inventory mismatch")
        hardware=dict(gpu_uuids=sorted(r["uuid"] for r in gpu))
    model_cfg=read(scope/"models.json")["args"]["llm_configs"]
    check(len(model_cfg)==1,"single model required")
    opts=model_cfg[0]
    model=opts["model_loading_config"]["model_id"]
    path=Path(opts["model_loading_config"]["model_source"])
    model_files=hash_paths([path/"config.json",*path.glob("*.safetensors")])
    check(any(n.endswith(".safetensors") for n in model_files),"no model weights")
    tokenizer_files=hash_paths([p for p in path.iterdir() if p.is_file() and
            (p.name.startswith(("tokenizer","vocab.","merges.","chat_template")) or p.name=="special_tokens_map.json")])
    runtime=RideClient(ready["management"],token=(scope/"management.token").read_text().strip(),timeout=10)
    return dict(candidate_sha256=object_hash(ready["versions"]),configuration_sha256=object_hash(model_cfg),
                model_revision_sha256=object_hash(model_files),tokenizer_sha256=object_hash(tokenizer_files),
                model=model,workspace=runtime.status()["workspace"],noop_type="serve-kv",request_type="request-throttling-managed",
                **hardware,model_files=model_files,tokenizer_files=tokenizer_files)


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("action",choices=["create","verify"])
    p.add_argument("root",type=Path)
    p.add_argument("--scope",type=Path,default=os.getenv("RIDE_RUN_DIR"))
    a=p.parse_args()
    check(a.scope and os.getenv("RIDE_SHAPE") in (None,"native","capacity"),"eligible fixed model release required")
    root=scoped(a.root);root.mkdir(parents=True,exist_ok=True)
    scope=scoped(a.scope)
    bound=live(root,scope)
    if a.action=="create":write(root/"binding.json",bound)
    else:check(read(root/"binding.json")==bound,"candidate, hardware or model binding changed")
    # Scope-specific run receipts do not enter the cross-generation identity digest.
    attestation=root/(scope.name+"-identity.json")
    ready=read(scope/"ready.json")
    record=dict(run=scope.name,shape=os.getenv("RIDE_SHAPE"),model_job=ready["job"],model_endpoint=ready["endpoint"],
                binding=object_hash(bound),routing=ready["routing_env"],application=ready["application"])
    if attestation.exists():check(record==read(attestation),"target generation changed")
    else:write(attestation,record)
    print(json.dumps(record))
