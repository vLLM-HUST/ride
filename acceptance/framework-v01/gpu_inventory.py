"""Record physical UUIDs and used VRAM on exactly the four registered application nodes."""
import json, sys, time
from pathlib import Path
from access import api, submit, SESSION

p=Path(__file__).resolve().parent/sys.argv[1]
events=[json.loads(l) for l in (p/"events.jsonl").read_text().splitlines()]
identity,=[r for r in events if r["event"]=="identity"]
assert api("/api/version")["session_name"]==SESSION
nodes=[ip for _,ip in identity["nodes"]]
assert len(set(nodes))==4
source="""
import json,ray,subprocess
ray.init(address='auto')
@ray.remote(num_cpus=0,max_retries=0)
def probe():
    gpu=subprocess.check_output(['nvidia-smi','--query-gpu=uuid,name,memory.used,memory.total','--format=csv,noheader,nounits'],text=True)
    return {'node':ray.util.get_node_ip_address(),'gpu':gpu.strip().splitlines()}
print('GPU_INVENTORY',json.dumps(ray.get([probe.options(resources={'node:'+ip:.001}).remote() for ip in NODES])))
""".replace("in NODES","in "+repr(nodes))
name="ride-v01-inventory-"+p.name+"-"+str(time.time_ns())
submit(name,source)
while (state:=api("/api/jobs/"+name)["status"]) in ("RUNNING","PENDING"):time.sleep(2)
if state!="SUCCEEDED":raise RuntimeError(state)
data,=[json.loads(line.removeprefix("GPU_INVENTORY ")) for line in api("/api/jobs/"+name+"/logs")["logs"].splitlines() if line.startswith("GPU_INVENTORY ")]
if {r["node"] for r in data}!=set(nodes):raise ValueError("Incomplete inventory")
(p/"gpu-inventory.json").write_text(json.dumps({"job":name,"timestamp":time.time(),"devices":data},indent=2)+"\n")
print(data)
