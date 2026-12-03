import json, ray, socket
from pathlib import Path
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
@ray.remote(num_cpus=0)
def check():
    from pathlib import Path
    import socket
    d=Path("/data/shared_upload/myc-ride-v01-4010838d/three-r2")
    out={"node":socket.gethostname(),"run":list(x.name for x in d.glob("*"))}
    if (d/"head").is_file():
        h,p=(d/"head").read_text().split(":")
        with socket.socket() as s:
            s.settimeout(1)
            out["tcp"]=s.connect_ex((h,int(p)))
    return out
ray.init(address="auto");print("DIAG",json.dumps(ray.get([check.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n["NodeID"],False)).remote() for n in ray.nodes() if n["Alive"]])))
