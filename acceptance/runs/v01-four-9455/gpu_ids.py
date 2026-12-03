import importlib.metadata as md, json, os, pathlib, subprocess, ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
def inspect():
    from pathlib import Path
    import socket
    out={"pod":socket.gethostname(),"ip":ray.util.get_node_ip_address(),"runtime":{}}
    for name in ("ray","vllm","torch","ride-control-plane"):
        try:out["runtime"][name]=md.version(name)
        except md.PackageNotFoundError:pass
    for p in ("/models","/data/shared_upload","/share","/dev/shm"):
        f=Path(p)
        if f.is_dir():
            out[p]=[x.name for x in sorted(f.iterdir()) if p=="/models" or any(s in x.name.lower() for s in ("qwen","wheel","120","ray260","model","scale"))][:100]
    q=subprocess.run(["nvidia-smi","--query-gpu=uuid,name,memory.total,memory.used","--format=csv,noheader"],capture_output=True,text=True) if __import__("shutil").which("nvidia-smi") else None
    out["gpu"]=q.stdout.strip() if q else None
    return out
ray.init(address="auto",logging_level="ERROR")
probe=ray.remote(num_cpus=0)(inspect)
nodes=[n for n in ray.nodes() if n["Alive"]]
futures=[probe.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n["NodeID"],False)).remote() for n in nodes]
print("INVENTORY",json.dumps(ray.get(futures),ensure_ascii=False))
