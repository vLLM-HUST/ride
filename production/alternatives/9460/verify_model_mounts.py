"""Compare each current Pod's model bytes with the previously frozen model lock."""
import argparse
import concurrent.futures
import json
from pathlib import Path
import shlex
import subprocess

p=argparse.ArgumentParser(description=__doc__)
p.add_argument("output",type=Path)
a=p.parse_args()
here=Path(__file__).resolve().parent
expected=json.loads((here/"model-05-lock.json").read_text())["files_sha256"]
k="kubectl -n coder-workspaces"
ssh=["ssh","-o","BatchMode=yes","npc-tohk-209"]
pods=json.loads(subprocess.check_output(ssh+[k+" get pods -l ray.io/cluster=ray-admin-myc-ride-prod-260 -o json"]))["items"]
if len(pods)!=4:raise ValueError("Expected four scoped Pods")
def observe(pod):
    name=pod["metadata"]["name"];node=pod["spec"]["nodeName"]
    container,=[c["name"] for c in pod["spec"]["containers"] if c["name"] in ("ray-head","ray-worker")]
    cmd="cd /data/shared_upload/myc-ride-prod-260-assets/Qwen2.5-0.5B-Instruct && sha256sum "+shlex.join(sorted(expected))
    out=subprocess.run(ssh+[k+" exec "+name+" -c "+container+" -- sh -c "+shlex.quote(cmd)],capture_output=True,text=True)
    return dict(pod=name,pod_uid=pod["metadata"]["uid"],node=node,exit=out.returncode,sha256=out.stdout.splitlines())
with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:rows=list(ex.map(observe,pods))
with a.output.open("x") as f:json.dump(rows,f,indent=2);f.write("\n")
if any(row["exit"] or {n:h for h,n in (s.split() for s in row["sha256"])}!=expected for row in rows):
    raise ValueError("Model bytes disagree with frozen lock")
print("verified",len(rows),"pods on",len({r["node"] for r in rows}),"hosts")
