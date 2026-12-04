"""Save live native provenance then release that exact model for the dual-model qualification window."""
import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from rebuild import BASE,within

HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
WAIT="""import json,sys,time,urllib.request
from pathlib import Path
b=Path(sys.argv[1]);run=sys.argv[2]
auth=(b/'management/ray.token').read_text().strip()
def get(path):
    r=urllib.request.Request('http://127.0.0.1:18675'+path,headers={'Authorization':'Bearer '+auth})
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(r,timeout=10) as res:return json.load(res)
deadline=time.monotonic()+600
while time.monotonic()<deadline:
    assert json.loads((b/'active.json').read_text())['run']==run
    own=b/'serving'/('owner-'+run+'.json')
    row=get('/api/serve/applications/')['applications'].get('myc-ride-9460-qwen')
    job=get('/api/jobs/myc-ride-9460-qwen-7b58ea8773c1')
    print(json.dumps(dict(time=time.time(),job=job['status'],status=(row or {}).get('status'),owned=own.exists(),deployments={n:d['status'] for n,d in (row or {}).get('deployments',{}).items()})),flush=True)
    if job['status'] in ('STOPPED','FAILED','SUCCEEDED'):raise RuntimeError('native Job terminated')
    if own.exists() and row and row['status']=='RUNNING' and row['last_deployed_time_s']==json.loads(own.read_text())['deployed']:break
    time.sleep(4)
else:raise RuntimeError('native model did not become Ready')
"""


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--expected-run",required=True)
    p.add_argument("--expected-runtime",required=True)
    p.add_argument("--evidence",type=Path,required=True)
    a=p.parse_args()
    out=a.evidence
    live=json.loads((out/"live.json").read_bytes())
    check=live["release"]["run"]==a.expected_run and len(live["physical"])==4
    if not check:raise ValueError("wrong active recovery")
    head,=[n["pod"] for n in live["physical"] if n["ip"]==live["release"]["head"]]
    with (out/"native-timeline.jsonl").open("xb") as f:
        within(head,[BASE+"/venv/bin/python","-u","-c",WAIT,BASE,a.expected_run],stdout=f)
    def save(name,argv):
        with (out/(name+".json")).open("xb") as f,(out/(name+".stderr")).open("xb") as e:
            subprocess.run([sys.executable,*map(str,argv)],stdout=f,stderr=e,check=True)
    smoke=[HERE/"smoke.py"]
    src=["--live",out/"live.json","--expected-run",a.expected_run]
    save("native-response",[*smoke,"check",*src])
    ops=ROOT/"study"/"operate.py"
    gen=["--expected-run",a.expected_run]
    save("bind",[ops,"bind",*gen,"--operation","initial-native"])
    row=json.loads((out/"bind.json").read_bytes())["result"]
    if row["native_owner"]["runtime"]!=a.expected_runtime:raise ValueError("different RIDE Runtime")
    seal=row["binding_sha256"]
    save("binding-verified",[ops,"verify",*gen,"--operation","native-seal-check","--expected-binding",seal])
    save("native-removed",[*smoke,"remove",*src])
    data,=[json.loads(l) for l in (out/"native-removed.json").read_text().splitlines() if l.startswith('{"removed":')]
    if data.get("removed")!="myc-ride-9460-qwen":raise ValueError("missing native remove receipt")
    save("matrix-waiting",[ROOT/"study"/"operate_matrix.py","submit",*gen,"--expected-runtime",a.expected_runtime,
          "--expected-binding",seal,"--calibration-scope",row["run"]])
    print(json.dumps(dict(binding=seal,scope=row["run"],retired=data,coordinator=json.loads((out/"matrix-waiting.json").read_bytes()))))


if __name__=="__main__":main()
