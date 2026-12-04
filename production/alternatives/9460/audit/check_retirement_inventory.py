"""Dry-run targeted retirement validation on real registered resources without stopping anything."""
import argparse
import json
from pathlib import Path
import sys


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("generation","manager","runtime"):p.add_argument(name)
    a=p.parse_args();directory=Path(__file__).resolve().parents[1]/"control";sys.path.insert(0,str(directory))
    from operate import invoke,KUBE,BASE
    lib=(directory/"retire_control.py").read_bytes()
    code='''import json,sys,urllib.request,urllib.parse
from pathlib import Path
gen,manager,runtime=sys.argv[1:]
root=Path("/workspace/home/ride-production-260");scope=root/"control-state"/gen/manager
read=lambda p:json.loads(p.read_bytes())
active=read(root/"active.json");owner=read(scope/"runtime-owner.json")
assert owner["runtime"]==runtime and active["run"]==gen and active["dashboard"]=="http://127.0.0.1:18675"
client=urllib.request.build_opener(urllib.request.ProxyHandler({}))
def get(url,key=None):
 headers={"Authorization":"Bearer "+Path(key).read_text().strip()} if key else {}
 return json.load(client.open(urllib.request.Request(url,headers=headers),timeout=8))
state=get("http://127.0.0.1:18676/api/v1/status",scope/"management.token");assert state["run_id"]==runtime and state["workspace"]==owner["workspace"]
apps=get(active["dashboard"]+"/api/serve/applications/",active["token_file"])["applications"]
jobs={j["submission_id"]:j["status"] for j in get(active["dashboard"]+"/api/jobs/",active["token_file"]) if j["submission_id"]}
data=[]
for kind in ("model_services","controllers"):
 for row in state[kind]:
  end=row["job_status"] in terminal
  item=dict(kind=kind,id=row["id"],job=row["job_id"],registered_state=row["job_status"],ray_state=jobs.get(row["job_id"]))
  if not end:item["validation"]="RUNNING"
  elif row["id"]=="system-observer":item["validation"]="observer-specific-precondition"
  else:
   scoped=dict(state,model_services=[],controllers=[]);scoped[kind]=[row]
   try:
    checked=reconcile(scope,scoped,jobs.__getitem__,apps)
    assert len(checked)==1 and checked[0]["job"]==row["job_id"]
    item["validation"]="bound-terminal"
   except (ValueError,KeyError,FileNotFoundError,AssertionError) as exc:
    item["validation"]="unresolved";item["reason"]=str(exc)
  data.append(item)
print(json.dumps(dict(generation=gen,management_job=manager,runtime=runtime,apps=sorted(apps),resources=data)))
'''
    task="exec(compile("+repr(lib)+",'retire_control','exec'),m:={'__name__':'retirement_audit'});reconcile=m['reconciled'];terminal=m['TERMINAL'];exec("+repr(code)+")"
    pods=json.loads(invoke(KUBE+["get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)
    head,=[r["metadata"]["name"] for r in pods["items"] if r["status"]["phase"]=="Running"]
    got=json.loads(invoke(KUBE+["exec",head,"-c","ray-head","--",BASE+"/venv/bin/python","-c",task,a.generation,a.manager,a.runtime]).stdout)
    print(json.dumps(got,indent=2))


if __name__=="__main__":main()
