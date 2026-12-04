"""Cross-check four current Ray Job identities from a separate, read-only workspace Job."""
import json, re, sys, time
from pathlib import Path
from access import SESSION, api, submit

name=sys.argv[1]
assert re.fullmatch("framework[a-z0-9]{2,16}",name) and api("/api/version")["session_name"]==SESSION
script="""
import json, ray, time
ray.init(address='auto')
@ray.remote(num_cpus=0,resources={'node:10.72.2.73':.001},max_retries=0)
def read(name):
    import requests
    client=requests.Session()
    client.trust_env=False
    def get(url):
        response=client.get(url,timeout=10)
        response.raise_for_status()
        return response.json()
    app='ride-v01-'+name
    root='http://127.0.0.1:18676/api/v1/'
    resources={}
    for category,resource in [('model-services',app)]+[('controllers',name+'-'+mod) for mod in ('request','kv','instance')]:
        row=get(root+category+'/'+resource)
        resources[resource]={k:row[k] for k in ('id','job_id','job_status','type','ready','endpoint')}
    return dict(unix=time.time(),resources=resources,catalog=get('http://127.0.0.1:18671/'+app+'/v1/models'))
print('READ_RESULT',json.dumps(ray.get(read.remote(NAME))))
""".replace("read.remote(NAME)", "read.remote("+repr(name)+")")
job="ride-v01-observe-"+name+"-"+str(time.time_ns())
submit(job,script)
while (status:=api("/api/jobs/"+job)["status"]) in ("PENDING","RUNNING"):
    time.sleep(2)
log=api("/api/jobs/"+job+"/logs")["logs"]
if status!="SUCCEEDED":raise RuntimeError(log[-800:])
row,=[json.loads(l.removeprefix("READ_RESULT ")) for l in log.splitlines() if l.startswith("READ_RESULT ")]
row["observer_job"]=job
folder=Path(__file__).resolve().parent/name
(folder/"independent-readback.json").write_text(json.dumps(row,indent=2)+"\n")
assert len(row["resources"])==4 and all(r["ready"] and r["job_status"]=="RUNNING" for r in row["resources"].values())
assert any(m["id"]=="qwen" for m in row["catalog"]["data"])
print(job,"observed",[(r['type'],r['ready']) for r in row['resources'].values()])
