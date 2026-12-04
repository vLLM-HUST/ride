"""Export application identities without runtime environments or credentials."""
import json
import os
import time
from serve_qwen import APP, SCOPE, dashboard

os.environ["RAY_AUTH_TOKEN"]=(SCOPE/"management/ray.token").read_text().strip()
item=dashboard()["applications"].get(APP)
values=None if item is None else {
    "status":item["status"],"route":item["route_prefix"],"epoch":item["last_deployed_time_s"],
    "deployments":{n:{"target":d["target_num_replicas"],"status":d["status"],
                      "replicas":[{k:r.get(k) for k in ("actor_id","replica_id","state","node_id","node_ip","pid")}
                                  for r in d["replicas"]]} for n,d in item["deployments"].items()},
}
print(json.dumps({"time":time.time(),"application":APP,"details":values}))
