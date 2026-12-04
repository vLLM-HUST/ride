"""Verify revoked credentials and scan actual generation logs without exporting credentials or log text."""
import json
import os
from pathlib import Path
import time
from urllib.request import ProxyHandler,Request,build_opener
from urllib.error import HTTPError

ROOT=Path("/workspace/home/ride-production-260")

def scan(folder, extra_files, secret):
    if not folder.is_dir():raise ValueError("Missing raw Ray log directory")
    files=sorted({*folder.rglob("*"),*extra_files})
    total=0
    count=0
    hits=[]
    unreadable=[]
    for path in files:
        if path.is_symlink() or not path.is_file():continue
        try:
            with path.open("rb") as stream:
                previous=b""
                seen=False
                while block:=stream.read(1024*1024):
                    chunk=previous+block
                    if secret in chunk:seen=True
                    total+=len(block)
                    previous=chunk[-(len(secret)-1):]
                count+=1
                if seen:hits.append(path.name)
        except OSError as e:unreadable.append({"file":path.name,"error":type(e).__name__})
    return dict(files=count,bytes=total,credential_matches=hits,unreadable=unreadable)


def main():
    import importlib
    record=json.loads((ROOT/"active.json").read_text())
    auth=(ROOT/"management/ray.token").read_text().strip()
    os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=auth)
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    from urllib.parse import urlsplit
    if urlsplit(record["dashboard"]).hostname!="127.0.0.1":raise ValueError("Unexpected endpoint")
    def response(secret):
        req=Request(record["dashboard"]+"/api/jobs/",headers={"Authorization":"Bearer "+secret})
        try:
            with build_opener(ProxyHandler({})).open(req,timeout=5) as r:return r.status
        except HTTPError as e:return e.code
    retired=list((ROOT/"management").glob("retired-*.token"))
    if not retired:raise ValueError("Rotation is required for this audit")
    previous=[response(p.read_text().strip()) for p in retired]
    current=response(auth)
    if current!=200 or any(s not in (401,403) for s in previous):raise ValueError("Credential rotation failed")
    ray.init(address=record["gcs"],logging_level="ERROR")
    @ray.remote(num_cpus=0,max_retries=0)
    def examine(run):
        # Read the local job-managed capability inside the dedicated worker.
        active=json.loads((ROOT/"active.json").read_text())
        if active["run"]!=run:raise ValueError("Generation changed")
        key=(ROOT/"management/ray.token").read_bytes().strip()
        ip=ray.util.get_node_ip_address()
        loc=Path("/tmp/r9460-"+run[-8:])/"ray"/"session_latest"/"logs"
        receipt=scan(loc,[Path(active["scope"])/(ip+".log")],key)
        return {"ip":ip,"run":run,**receipt}
    nodes=[n for n in ray.nodes() if n["Alive"] and n["Resources"].get("ride9460")==1]
    if len(nodes)!=4:raise ValueError("Four-node readback required")
    rows=ray.get([examine.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n["NodeID"],False)).remote(record["run"]) for n in nodes])
    result=dict(time_unix=time.time(),run=record["run"],new_token_http=current,old_token_http=previous,nodes=rows)
    print(json.dumps(result,indent=2))
    if any(not r["files"] or not r["bytes"] or r["unreadable"] or r["credential_matches"] for r in rows):
        raise SystemExit(3)

if __name__=="__main__":main()
