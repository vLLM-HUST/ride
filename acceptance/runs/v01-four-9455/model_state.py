import json, pathlib, ray, socket, hashlib, shutil
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
@ray.remote(num_cpus=0)
def probe():
    out={"pod":socket.gethostname(),"models":{}}
    for loc in ["/models/Qwen2.5-0.5B-Instruct","/data/shared_upload/myc-instance-9455-1119-r1-model"]:
        p=pathlib.Path(loc)
        cfg=p/"config.json"
        out["models"][loc]={"config":hashlib.sha256(cfg.read_bytes()).hexdigest() if cfg.is_file() else None,"weight_bytes":sum(f.stat().st_size for f in p.glob("*.safetensors"))}
    return out
ray.init(address="auto")
print("MODELS",json.dumps(ray.get([probe.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n["NodeID"],False)).remote() for n in ray.nodes() if n["Alive"]])))
