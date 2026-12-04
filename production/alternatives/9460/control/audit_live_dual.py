"""Independently inspect both dashboards and the Mod owner observations after qualification."""
import json
from pathlib import Path
import sys
import urllib.error
import urllib.request

run,runtime,management,service=sys.argv[1:]
base=Path("/workspace/home/ride-production-260")
record=json.loads((base/"active.json").read_bytes())
if record["run"]!=run:raise ValueError("Private generation drift")
scope=base/"control-state"/run/management
owner=json.loads((scope/"runtime-owner.json").read_bytes())
if (owner["runtime"], owner["job"])!=(runtime, management):raise ValueError("Runtime owner drift")
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
token=Path(record["token_file"]).read_text().strip()

def get(url,auth=None):
    req=urllib.request.Request(url,headers={"Authorization":"Bearer "+auth} if auth else {})
    try:
        with opener.open(req,timeout=10) as response:return response.status,json.load(response)
    except urllib.error.HTTPError as error:return error.code,None

target=scope/service
model=json.loads((target/"owner.json").read_bytes())["job"]
private=record["dashboard"]
out="http://127.0.0.1:8265"
def jobs(identity,expected):
    pc,pr=get(private+"/api/jobs/"+identity, token)
    oc,_=get(out+"/api/jobs/"+identity)
    if (pc,pr["submission_id"],pr["status"],oc)!=(200,identity,expected,404):
        raise ValueError("Wrong Job placement or status")
    return dict(submission_id=identity,ray_job=pr["job_id"],private_code=pc,outer_code=oc,status=pr["status"])

receipt={"private_generation":run,"managed_model":jobs(model,"RUNNING"),"roles":{}}
for role in ("request","kv","instance"):
    fs=target/"mods"/role
    obs=json.loads((fs/"observed.json").read_bytes())
    stopped=json.loads((fs/"stopped.json").read_bytes())
    binding=json.loads((fs/"job.json").read_bytes())
    if model!=obs["model_job"] or obs["job_id"]!=stopped["job_id"] or binding["job_id"]!=obs["job_id"]:
        raise ValueError("Mod owner differs")
    if obs["snapshot"].get("configuration_sha256",obs["snapshot"].get("owner_uid"))!=binding["config_sha256"]:
        raise ValueError("Process or actor did not return the actual registered configuration identity")
    receipt["roles"][role]=dict(binding=binding,healthy_observation=obs,after=jobs(stopped["job_id"],"STOPPED"),
                                before_stop_request=stopped["model_before_stop"]["id"],after_stop_request=stopped["model_after_stop"]["id"])
status_code,apps=get(private+"/api/serve/applications/",token)
appname=service+"-"+receipt["managed_model"]["ray_job"]
if status_code!=200 or apps["applications"][appname]["status"]!="RUNNING":raise ValueError("Owned app not Ready")
receipt["applications"]={k:v["status"] for k,v in apps["applications"].items()}
print(json.dumps(receipt,indent=2))
