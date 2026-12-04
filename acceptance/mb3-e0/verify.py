import json,re,sys
from pathlib import Path
p=Path(__file__).resolve().parent/sys.argv[1]
events=[json.loads(s) for s in (p/"effects.jsonl").read_text().splitlines()]
r={e["event"]:e["data"] for e in events}
t={e["event"]:e["t"] for e in events}
assert json.loads((p/"job.json").read_text())["status"]=="SUCCEEDED"
assert "following deployment(s) have autoscaling configured" in r["conflict"]
targets=[(r[k]["target"],r[k]["ready"]) for k in ("initial","two","one")]
assert targets==[(1,1),(2,2),(1,1)]
ids={x["replica_id"] for x in r["two"]["replicas"]}
assert len(ids)==2
text=(p/"ray.log").read_text()
pairs=re.findall(r"LLMServer:e0-qwen (\w+) (e0-stream-[0-7]) -- CALL chat OK",text)
assert {x for x,_ in pairs}==ids
assert len(set(pairs))==8 and len({request for _,request in pairs})==8
assert {s["request"] for s in r["streams"]}=={f"e0-stream-{i}" for i in range(8)}
assert all(s["usage"]["completion_tokens"]==512 and s["end"]>=t["down"] for s in r["streams"])
survivor=r["one"]["replicas"][0]["node_id"]
victim,=[x["node_id"] for x in r["two"]["replicas"] if x["node_id"]!=survivor]
def device(event):
    gpu=next(n["gpu"] for n in r[event]["nodes"] if n["node"]==victim)
    return gpu.split(", ")[0],int(gpu.split(", ")[1])
gpu,before=device("before")
gpu2,loaded=device("two_gpu")
gpu3,released=device("gpu_release_sample")
assert gpu==gpu2==gpu3 and loaded>before+1000 and released<=before+64
assert r["up"]["status"]==r["down"]["status"]=="ACCEPTED"
assert r["two_gpu"]["available_gpu"]==0 and r["gpu_release_sample"]["available_gpu"]==1
assert r["stopped"]["status"]=="STOPPED" and r["after_exit"]["usage"]["completion_tokens"]==16 and r["cleanup"]==[]
print(json.dumps(dict(status="PASS",target_ready=targets,access_log_pairs=sorted(set(pairs)),completed_streams=len(r["streams"]),victim_gpu=gpu,vram_mib=[before,loaded,released],writer=r["writer"],up_to_ready_s=t["two"]-t["up"],after_exit=r["after_exit"]),indent=2))
