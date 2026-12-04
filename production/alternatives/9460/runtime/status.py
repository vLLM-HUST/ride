"""Read independent cluster membership, auth and scheduler identity from the serving head."""
import argparse
import json
from pathlib import Path
import os
import urllib.request
import urllib.error

base=Path("/workspace/home/ride-production-260")
row=json.loads((base/"active.json").read_text())
auth=(base/"management/ray.token").read_text().strip()
os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=auth)
import ray
assert ray.__version__=="2.60.0"
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
url=row["dashboard"]+"/api/version"
try:
    opener.open(url,timeout=5)
except urllib.error.HTTPError as e:
    denied=e.code
else:
    raise ValueError("Ray Dashboard accepted an anonymous request")
if denied not in (401,403):raise ValueError("Unexpected dashboard response")
with opener.open(urllib.request.Request(url,headers={"Authorization":"Bearer "+auth}),timeout=5) as response:
    dashboard=json.load(response)
if dashboard["ray_version"]!="2.60.0":raise ValueError(dashboard)
ray.init(address=row["gcs"],namespace="ride9460-verify",logging_level="ERROR")
nodes=[{"node":n["NodeID"],"ip":n["NodeManagerAddress"],"resources":n["Resources"]} for n in ray.nodes() if n["Alive"]]
if len(nodes)!=4 or any(n["resources"].get("NPU")!=1 or n["resources"].get("ride9460")!=1 for n in nodes):
    raise ValueError("Private membership not Ready: "+str(nodes))
physical=[json.loads(p.read_text()) for p in sorted(Path(row["scope"]).glob("10.*.json"))]
if {n["ip"] for n in nodes}!={r["ip"] for r in physical} or len({(r.get("host"),r["device"]) for r in physical})!=4:
    raise ValueError("Physical pod assignment mismatch")
print(json.dumps({"workspace":"myc-ride-prod-260","ray":ray.__version__,"dashboard":dashboard,
                  "anonymous_http":denied,"release":row,"nodes":nodes,"physical":physical},indent=2))
ray.shutdown()
