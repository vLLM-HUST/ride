"""Rebuild only the failed private Ray generation after independent four-device Kubernetes and outer Ray readback."""
import argparse
import json
from pathlib import Path
import shlex
import subprocess
import sys
import time

HERE=Path(__file__).resolve().parent
SRC=HERE.parent/"runtime"
BASE="/workspace/home/ride-production-260"
NS="coder-workspaces"


def within(head,argv,**kwargs):
    return subprocess.run(["ssh","-o","BatchMode=yes","-o","LogLevel=ERROR","npc-tohk-209",
                           shlex.join(["kubectl","-n",NS,"exec","-i",head,"-c","ray-head","--",*argv])],check=True,**kwargs)


OUTER="""import json,os,sys,socket
from pathlib import Path
base=Path(sys.argv[1]); previous=sys.argv[2]; topology=json.load(sys.stdin)
from ray.job_submission import JobSubmissionClient
import ray
assert ray.__version__=="2.48.0"
active=json.loads((base/"active.json").read_bytes())
assert active["run"]==previous
jobs=JobSubmissionClient("http://127.0.0.1:8265")
assert jobs.get_job_status(previous).is_terminal()
assert not [j for j in jobs.list_jobs() if j.submission_id and j.submission_id.startswith("ride-9460-private-") and not j.status.is_terminal()]
ray.init(address="auto",logging_level="ERROR")
actual=[n["NodeManagerAddress"] for n in ray.nodes() if n["Alive"] and n["Resources"].get("NPU")==1]
assert sorted(actual)==sorted(topology["nodes"]) and ray.cluster_resources().get("NPU")==ray.available_resources().get("NPU")==4
assert socket.gethostname()==topology["nodes"][topology["head"]]["pod"]
for port in (18379,18675,18671,18676):
    with socket.socket() as s:
        s.settimeout(.4); assert s.connect_ex(("127.0.0.1",port))!=0
# Preserve the old generation's topology under runs/. Atomically publish this Ready workspace topology.
path=base/"artifacts/topology.json"
temp=path.with_name("topology."+str(os.getpid())+".tmp")
with temp.open("x") as f:json.dump(topology,f);f.flush();os.fsync(f.fileno())
os.replace(temp,path)
print(json.dumps(dict(previous=previous,prior_status=jobs.get_job_status(previous).value,outer_ray=ray.__version__,
                      outer_nodes=sorted(actual),free_npu=ray.available_resources()["NPU"])))
"""


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--expected-previous",required=True)
    p.add_argument("--evidence",type=Path,required=True)
    a=p.parse_args()
    out=a.evidence;out.mkdir(exist_ok=False)
    data=subprocess.check_output([sys.executable,str(SRC/"bind.py"),"--require-cross-node"])
    topology=json.loads(data)
    hosts=[n["host"] for n in topology["nodes"].values()]
    if sorted(hosts)!=sorted(["host-192-168-0-4"]*2+["host-192-168-0-5"]*2):raise ValueError("the two-host 2+2 allocation is not Ready")
    (out/"topology.json").write_bytes(data)
    head=topology["nodes"][topology["head"]]["pod"]
    with (out/"preflight.json").open("xb") as f:
        within(head,["python3","-c",OUTER,BASE,a.expected_previous],input=data,stdout=f)
    with (out/"start.log").open("xb") as f:
        within(head,["bash",BASE+"/artifacts/start.sh"],stdout=f,stderr=subprocess.STDOUT)
    limit=time.monotonic()+240
    while True:
        try:
            state=within(head,[BASE+"/venv/bin/python",BASE+"/artifacts/status.py"],capture_output=True,timeout=35)
            (out/"live.json").write_bytes(state.stdout)
            break
        except (subprocess.CalledProcessError,subprocess.TimeoutExpired):
            if time.monotonic()>limit:raise
            time.sleep(4)
    row=json.loads(state.stdout)
    assert row["release"]["run"]!=a.expected_previous and row["ray"]=="2.60.0" and len(row["nodes"])==4
    print(json.dumps({"run":row["release"]["run"],"gcs":row["release"]["gcs"],"head_pod":head,"dashboard":row["release"]["dashboard"]}))


if __name__=="__main__":main()
