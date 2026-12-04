"""Verify the owned Serve application via its real OpenAI entry point after credential rotation."""
import argparse
import json
import os
from pathlib import Path
import time
from urllib.error import URLError
from urllib.request import ProxyHandler,Request,build_opener
import uuid

p=argparse.ArgumentParser()
p.add_argument("--application",default="myc-ride-9460-qwen")
p.add_argument("--expected-run",required=True)
p.add_argument("--port",type=int,default=18671)
p.add_argument("--ready-deadline",type=int,default=600)
a=p.parse_args()
root=Path("/workspace/home/ride-production-260")
active=json.loads((root/"active.json").read_text())
if a.expected_run!=active["run"] or not a.application.startswith("myc-ride-9460-") or not (1024<a.port<65536):
    raise ValueError("Owned generation, application name, and local port required")
auth=(root/"management/ray.token").read_text().strip()
http=build_opener(ProxyHandler({}))
def status():
    req=Request(active["dashboard"]+"/api/serve/applications/",headers={"Authorization":"Bearer "+auth})
    with http.open(req,timeout=10) as res:
        result=json.load(res)
    if res.status!=200:raise RuntimeError("Dashboard request failed")
    return result["applications"].get(a.application)

deadline=time.monotonic()+a.ready_deadline
while True:
    app=status()
    if app and app["status"]=="RUNNING":break
    if time.monotonic()>deadline:raise TimeoutError("Model Ready deadline exceeded")
    time.sleep(4)
base=f"http://127.0.0.1:{a.port}"+app["route_prefix"].rstrip("/")
with http.open(base+"/v1/models",timeout=15) as r:
    catalog=json.load(r)
if r.status!=200 or not catalog["data"]:raise ValueError("No real OpenAI catalog")
responses=[]
for item in catalog["data"]:
    request_id="ride-rotation-"+uuid.uuid4().hex
    body={"model":item["id"],"messages":[{"role":"user","content":"What is seven plus five? Answer in English."}],"temperature":0,"max_tokens":24}
    req=Request(base+"/v1/chat/completions",headers={"Content-Type":"application/json","X-Request-ID":request_id},
                data=json.dumps(body).encode())
    before=time.monotonic()
    with http.open(req,timeout=None) as response:
        answer=json.load(response)
    if (response.status!=200 or answer["model"]!=body["model"] or not answer["choices"][0]["message"]["content"]
            or min(answer["usage"]["prompt_tokens"],answer["usage"]["completion_tokens"])<1):raise ValueError("No completed model inference")
    responses.append(dict(request_id=request_id,body=body,http=response.status,seconds=time.monotonic()-before,response=answer))
after=status()
if after["status"]!="RUNNING" or app["last_deployed_time_s"]!=after["last_deployed_time_s"]:
    raise ValueError("Application changed during verification")
print(json.dumps(dict(run=active["run"],application=a.application,base=base,catalog=catalog,time_unix=time.time(),
    deployments={n:{"status":d["status"],"replicas":[{"id":r["replica_id"],"node":r.get("node_ip"),"state":r["state"]} for r in d["replicas"]]} for n,d in after["deployments"].items()},
    responses=responses),ensure_ascii=False,indent=2))
