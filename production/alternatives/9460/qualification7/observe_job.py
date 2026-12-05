"""Reattach read-only to a submitted Ray Job and require its actual terminal state and owner."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "control"))
from operate import KUBE, invoke

WORKER = """import json,requests,shlex,sys
from pathlib import Path
root=Path('/workspace/home/ride-production-260')
spec=json.loads(sys.argv[1]); active=json.loads((root/'active.json').read_bytes())
if active['run']!=spec['generation'] or active['dashboard']!='http://127.0.0.1:18675':raise ValueError('different cluster')
s=requests.Session();s.trust_env=False;s.headers['Authorization']='Bearer '+Path(active['token_file']).read_text().strip()
url=active['dashboard']+'/api/jobs/'+spec['job']
def fetch(target):
    r=s.get(target,timeout=10);r.raise_for_status();return r.json()
j=fetch(url);argv=shlex.split(j['entrypoint'])
def val(flag):return argv[argv.index(flag)+1] if flag in argv and argv.count(flag)==1 else None
if j.get('submission_id')!=spec['job'] or not all(val(k)==v for k,v in spec['options'].items()) or 'run' not in argv:
    raise ValueError('different Job or owner')
result={'job':j['submission_id'],'status':j['status'],'start_time':j.get('start_time'),'end_time':j.get('end_time'),'options':spec['options']}
if j['status']=='SUCCEEDED':
    receipts=[json.loads(l[len('RIDE_MIXED '):]) for l in fetch(url+'/logs')['logs'].splitlines() if l.startswith('RIDE_MIXED ')]
    receipt,=receipts
    if receipt['action']!='run' or receipt['private_run']!=spec['generation'] or receipt['run']!=spec['scope']:raise ValueError('incorrect terminal readback')
    result['result']=receipt
print(json.dumps(result))
"""


def terminal(folder):
    def read(name):
        return json.loads((folder / (name + ".json")).read_bytes())
    b = read("binding")["result"]
    op = "metrics7-run"
    spec = dict(generation=b["private_run"], scope=b["run"], job="ride-mixed-"+b["private_run"].split("-")[-1]+"-"+op,
                options={"--expected-run": b["private_run"], "--expected-model-job": read("model-start")["job_id"],
                         "--expected-runtime": read("manager2")["runtime"], "--operation": op,
                         "--manifest-sha256": read("freeze")["result"]["seal"]})
    while True:
        try:
            pods = json.loads(invoke(KUBE+["get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"]).stdout)
            head, = [p["metadata"]["name"] for p in pods["items"] if p["status"]["phase"]=="Running"]
            row = json.loads(invoke(KUBE+["exec",head,"-c","ray-head","--","python","-c",WORKER,json.dumps(spec)]).stdout)
        except subprocess.CalledProcessError as exc:
            if exc.returncode != 255:
                raise
            time.sleep(5)
            continue
        if row["status"] in ("SUCCEEDED","FAILED","STOPPED"):
            return row
        if row["status"] not in ("RUNNING","PENDING"):
            raise RuntimeError("unexpected Ray state")
        time.sleep(12)


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder",type=Path)
    print(json.dumps(terminal(parser.parse_args().folder),indent=2))
