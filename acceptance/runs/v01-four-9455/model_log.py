import json, ray
from pathlib import Path
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
@ray.remote(num_cpus=0)
def logs():
    files=sorted(Path("/tmp").glob("ride-rc-*/r/session_20*/logs/job-driver-ride-model-myc-ride-v01-four-*.log"),key=lambda p:p.stat().st_mtime)
    if files:
        p=files[-1]
        out=[l for l in p.read_text(errors="replace").splitlines() if any(k in l.lower() for k in ["error","adding","replica","memory","unavailable","killed","timed out","engine"]) and "token=" not in l.lower()]
        print("MODEL_LOG",p.name, json.dumps([l[:500] for l in out[-12:]]))
ray.init(address="auto");ray.get([logs.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n["NodeID"],False)).remote() for n in ray.nodes() if n["Alive"] and n["NodeManagerAddress"]=="10.72.2.73"])
