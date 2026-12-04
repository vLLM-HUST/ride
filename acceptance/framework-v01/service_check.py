"""Exercise the normal, activated request endpoint of one scoped service deployment."""
import json
import re
import sys
import time
from pathlib import Path

from access import api, submit, SESSION

run = sys.argv[1]
if not re.fullmatch("framework[a-z0-9]{2,16}", run) or api("/api/version")["session_name"] != SESSION:
    raise ValueError("Wrong run or workspace")
source = """
import json, requests, ray
ray.init(address='auto')
@ray.remote(num_cpus=0, resources={'node:10.72.2.73': .001}, max_retries=0)
def probe(run):
    client = requests.Session()
    client.trust_env = False
    url = 'http://127.0.0.1:18701'
    status = client.get(url+'/status', timeout=5)
    status.raise_for_status()
    program = 'service-check-'+run
    body = dict(model='qwen',program_id=program,messages=[dict(role='user',content='Name one planet.')],
                max_tokens=16,temperature=0)
    response = client.post(url+'/v1/chat/completions', json=body, headers={'X-Request-ID':program})
    response.raise_for_status()
    answer = response.json()
    assert answer['usage']['completion_tokens'] > 0 and answer['choices'][0]['message']['content']
    release = client.post(url+'/programs/release',json={'program_id':program})
    release.raise_for_status()
    return dict(program=program,usage=answer['usage'],response=answer['choices'][0]['message']['content'],
                endpoint=url,model=answer['model'],release=release.status_code)
print('SERVICE_RESULT',json.dumps(ray.get(probe.remote(RUN))))
""".replace("probe.remote(RUN)", "probe.remote("+repr(run)+")")
name = "ride-v01-svc-probe-"+run+"-"+str(time.time_ns())
job = api("/api/jobs/ride-v01-"+run)
if job["status"] != "RUNNING":
    raise RuntimeError("Scoped service Job is not running")
submit(name,source)
while (state:=api("/api/jobs/"+name)["status"]) in ("PENDING","RUNNING"):
    time.sleep(2)
logs=api("/api/jobs/"+name+"/logs")["logs"]
if state!="SUCCEEDED":
    raise RuntimeError(logs[-1000:])
row,=[json.loads(line.removeprefix("SERVICE_RESULT ")) for line in logs.splitlines() if line.startswith("SERVICE_RESULT ")]
row["probe_job"]=name
(Path(__file__).resolve().parent/run/"service-probe.json").write_text(json.dumps(row,indent=2)+"\n")
print(row)
