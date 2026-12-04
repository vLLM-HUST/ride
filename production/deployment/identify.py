"""Collect model tree digests on the four approved worker nodes before deployment."""
import json
import time
import uuid
from release import HERE, ROOT, access, check_platform, fetch_job, owned_job, save


def identify(state):
    profile=json.loads((HERE/"profile.json").read_text())
    check_platform(profile)
    target=state.root/"model-lock.json"
    if target.exists():raise ValueError("Model lock already exists. Use a fresh evidence directory to recalibrate.")
    src=(ROOT/"production/operations/model_identity.py").read_text().split('if __name__==',1)[0]
    code=src+"""
import ray
ray.init(address="auto")
@ray.remote(num_cpus=0,max_retries=0)
def read_disk(models):
    return {"ip":ray.util.get_node_ip_address(),
            "models":{name:inventory(c["directory"]) for name,c in models.items()}}
ips=sorted(PROFILE["nodes"])
rows=ray.get([read_disk.options(resources={"node:"+ip:.001}).remote(PROFILE["models"]) for ip in ips])
print("RIDE_MODEL_LOCK "+json.dumps(rows,sort_keys=True))
"""
    code=code.replace('ips=sorted(PROFILE','PROFILE='+repr(profile)+'\nips=sorted(PROFILE')
    name="ride-model-digest-"+uuid.uuid4().hex
    owned_job(name,code,submit_if_absent=True)
    deadline=time.monotonic()+3600
    while True:
        row=fetch_job(name)
        if row and row["status"] in ("FAILED","STOPPED","SUCCEEDED"):break
        if time.monotonic()>deadline:raise TimeoutError("Inventory is still running: "+name)
        time.sleep(4)
    if row["status"]!="SUCCEEDED":raise RuntimeError("Model inventory failed: "+name)
    logs=access.api("/api/jobs/"+name+"/logs")["logs"]
    rows,=[json.loads(l.removeprefix("RIDE_MODEL_LOCK ")) for l in logs.splitlines() if l.startswith("RIDE_MODEL_LOCK ")]
    if {r["ip"] for r in rows}!=set(profile["nodes"]):raise ValueError("Unmatched workers")
    for key,v in profile["models"].items():
        if any(r["models"][key]!=rows[0]["models"][key] for r in rows):raise ValueError("Worker model trees differ")
        if rows[0]["models"][key]["files"]["config.json"]["sha256"]!=v["config_sha256"]:
            raise ValueError("Frozen model identity changed")
    save(target,dict(session=profile["session"],nodes=profile["nodes"],operator_job=name,workers=rows))
    print(target)
