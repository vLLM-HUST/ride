"""Join request receipts, Serve replica identity, host logs and NVIDIA process readback."""
import argparse
import json
from pathlib import Path
import re
import shlex
import subprocess


def collect(root, ids):
    import socket
    def query(fields, gpu=True):
        cmd=["nvidia-smi","--query-"+("gpu=" if gpu else "compute-apps=")+fields,"--format=csv,noheader,nounits"]
        return subprocess.check_output(cmd,text=True).splitlines()
    evidence=[]
    sessions=root/"tmp/ray"
    link=sessions/"session_latest"
    latest=Path(link.readlink()).name if link.is_symlink() else sorted(p.name for p in sessions.glob("session_20*"))[-1]
    logs=sessions/latest/"logs/serve"
    for p in sorted([*logs.glob("*"), *logs.parent.glob("worker-*.err"), *logs.parent.glob("worker-*.out")]):
        if not p.is_file():continue
        with p.open(errors="replace") as f:
            for l in f:
                if "LLMServer:" in l and "CALL chat OK" in l and any(k in l for k in ids):evidence.append({"file":p.name,"line":l.strip()[:2400]})
    processes=[]
    for row in query("gpu_uuid,pid,used_gpu_memory",False):
        gpu,pid,used=[x.strip() for x in row.split(",")]
        process=Path("/proc")/pid
        try:
            import os
            owned=process.stat().st_uid==os.getuid() and os.path.samefile(process/"root/usr/bin/python3.12",root/"engine/usr/bin/python3.12")
        except OSError:owned=False
        processes.append({"gpu_uuid":gpu,"pid":int(pid),"memory_mib":used,"in_project_image":owned})
    return {"hostname":socket.gethostname(),"gpu":query("uuid,name,memory.used"),"processes":processes,"matches":evidence}


def audit(cfg,result,known_hosts):
    records={}
    ids={r["request_id"] for r in result["requests"]}
    if not ids or len(ids)!=len(result["requests"]):raise ValueError("Missing distinct request IDs")
    for n in cfg["nodes"]:
        cmd=["ssh","-oBatchMode=yes","-oStrictHostKeyChecking=yes","-oUserKnownHostsFile="+str(known_hosts),n["ssh"],
             shlex.join(["python3","-c",Path(__file__).read_text(),"--local",cfg["root"],*sorted(ids)])]
        records[n["ip"]]=json.loads(subprocess.check_output(cmd))
    joined=[]
    for r in result["capacity"]["replicas"]:
        local=records[r["node_ip"]]
        if len(local["gpu"])!=1:raise ValueError("Expected exactly one visible physical device on replica host")
        gpu=local["gpu"][0].split(",")[0]
        # The server process and GPU worker may be distinct. Preserve both PIDs explicitly.
        matches=[]
        for row in local["matches"]:
            if r["replica_id"].split("#")[-1] in row["file"] or r["replica_id"].split("#")[-1] in row["line"]:
                matches.extend(k for k in ids if k in row["line"])
        joined.append(dict(replica_id=r["replica_id"],actor_id=r["actor_id"],pid=r["pid"],host=local["hostname"],
                           node_ip=r["node_ip"],gpu_uuid=gpu,request_ids=sorted(set(matches)),device_processes=local["processes"]))
    good=len(joined)==cfg["model"]["replicas"] and len({r["gpu_uuid"] for r in joined})==len(joined) and all(r["request_ids"] and any(p["in_project_image"] and p["gpu_uuid"]==r["gpu_uuid"] for p in r["device_processes"]) for r in joined)
    return {"accepted":bool(good),"replicas":joined,"source":records}


if __name__=="__main__":
    import sys
    if sys.argv[1]=="--local":
        print(json.dumps(collect(Path(sys.argv[2]),sys.argv[3:])))
    else:
        p=argparse.ArgumentParser()
        for name in ("config","receipt","known_hosts","output"):p.add_argument(name,type=Path)
        a=p.parse_args();out=audit(json.loads(a.config.read_text()),json.loads(a.receipt.read_text()),a.known_hosts)
        a.output.write_text(json.dumps(out,indent=2)+"\n");sys.exit(0 if out["accepted"] else 1)
