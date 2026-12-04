"""Re-check only the log lines cited by fault correlation against the bound pod, worker and session."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys


def verify_files(run, checks):
    base=Path("/tmp/r9460-"+run[-8:]+"/ray/session_latest/logs").resolve(strict=True)
    results=[]
    for item in checks:
        relative=Path(item["path"])
        file=base/relative
        if not relative.parts or str(relative).startswith("/") or ".." in relative.parts or file.resolve()!=file or not file.is_file():
            raise ValueError("invalid worker log path")
        worker_id=item.get("worker_id")
        worker=bool(worker_id and re.fullmatch(r"worker-"+re.escape(worker_id)+r"-[a-fA-F0-9]+-"+str(item["pid"])+r"\.(?:err|out)(?:\.\d+)?",relative.name))
        if not (worker or
                (relative.parts[0]=="serve" and item["replica_id"] in relative.name)):
            raise ValueError("log filename not bound to actor PID or replica")
        with file.open("rb") as reader:
            observed=next((line for i,line in enumerate(reader,1) if i==item["line"]),None)
        if observed is None or hashlib.sha256(observed).hexdigest()!=item["line_sha256"] or item["id"].encode() not in observed:
            raise ValueError("physical log content/identifier changed")
        results.append({k:item[k] for k in ("id","actor_id","replica_id","kind","path","line","line_sha256")})
    return results


def audit(folder):
    from collections import defaultdict
    import shlex
    import subprocess
    source=json.loads((folder/"fault-request-log-correlation.json").read_bytes())
    record=json.loads((folder/"operate_mixed-check.json").read_bytes())["result"]
    release=json.loads((folder/"operate_dual-start.json").read_bytes())
    if source["study"]!=record["run"] or source["job"]!=release["job_id"]:raise ValueError("fault search targeted a different deployment")
    run=record["private_run"]
    if not re.fullmatch(r"ride-9460-private-[a-f0-9]{12}",run):raise ValueError("invalid private generation")
    ssh=["ssh","-o","BatchMode=yes","-o","LogLevel=ERROR","npc-tohk-209"]
    kube=["kubectl","-n","coder-workspaces"]
    def remote(args,data=None):
        return subprocess.run(ssh+[shlex.join(kube+args)],input=data,text=True,capture_output=True,check=True).stdout
    pods=json.loads(remote(["get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"]))["items"]
    pod_for={p["status"]["podIP"]:p for p in pods if p["status"]["phase"]=="Running" and not p["metadata"].get("deletionTimestamp")}
    worker_for={}
    for f in folder.glob("transition-readiness*.jsonl"):
        for row in f.read_text().splitlines():
            for replica in json.loads(row).get("dashboard",[]):
                if replica.get("actor_id") and replica.get("worker_id"):
                    actor=replica["actor_id"]
                    if actor in worker_for and worker_for[actor]!=replica["worker_id"]:raise ValueError("worker/actor identity changed")
                    worker_for[actor]=replica["worker_id"]
    work=defaultdict(list)
    for group in source["replica_logs"]:
        r=group["replica"]
        for hit in group["matches"]:
            if hit["path"] not in group["scanned"]:raise ValueError("uncited log path")
            work[r["node_ip"]].append({**hit,"worker_id":worker_for.get(r["actor_id"]),**{k:r[k] for k in ("actor_id","replica_id","pid")}})
    matches=[]
    for ip,checks in work.items():
        pod=pod_for[ip]
        role=pod["metadata"]["labels"]["ray.io/node-type"]
        result=remote(["exec","-i",pod["metadata"]["name"],"-c","ray-head" if role=="head" else "ray-worker","--",
                       "python","-","--worker",run,json.dumps(checks)],Path(__file__).read_text())
        matches.extend(json.loads(result))
    bad=[]
    for req in source["requests"]:
        ids={req[k] for k in ("request_id","response_request_id","response_id") if req.get(k)}
        links=[line for line in matches if line["id"] in ids]
        direct={r["actor_id"] for r in links if r["kind"] in ("engine_received_or_added","ray_handle")}
        bad.append(dict(program_id=req["program_id"],round=req["round"],returned_http_id=req.get("response_request_id"),
                        sse_id=req.get("response_id"),in_kill_window=True,matched_actors=sorted(direct),
                        unique_victim_match=direct=={source["killed_actor"]},verified_lines=links))
    return dict(scope=source["study"],job=source["job"],killed_actor=source["killed_actor"],failed_streams=bad)


if __name__=="__main__":
    if sys.argv[1:2]==["--worker"]:
        print(json.dumps(verify_files(sys.argv[2],json.loads(sys.argv[3]))))
    else:
        p=argparse.ArgumentParser(description=__doc__);p.add_argument("folder",type=Path)
        print(json.dumps(audit(p.parse_args().folder),indent=2))
