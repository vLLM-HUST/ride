"""Independently re-read the exact Serve log entry containing the returned HTTP ID and killed actor."""
from itertools import islice
import hashlib
import json
from pathlib import Path
import re
import sys


def entries(run,application,node_ip,victim,identifiers,records):
    base=Path("/tmp/r9460-"+run[-8:]+"/ray/session_latest/logs/serve").resolve(strict=True)
    out=[]
    for r in records:
        name=r["path"]
        if name!=f"proxy_{node_ip}.log" and not re.fullmatch("replica_"+re.escape(application)+r"_OpenAiIngress_[0-9a-zA-Z_-]+\.log",name):
            raise ValueError("wrong application or proxy file")
        file=base/name
        if file.resolve()!=file or not 0<r["lines"]<=4096 or r["start_line"]<1:raise ValueError("invalid source range")
        with file.open("rb") as f:block=list(islice(f,r["start_line"]-1,r["start_line"]+r["lines"]-1))
        raw=b"".join(block)
        if len(block)!=r["lines"] or hashlib.sha256(raw).hexdigest()!=r["line_sha256"]:raise ValueError("cited bytes changed")
        log_header=re.compile(rb"^(?:INFO|ERROR|WARNING|DEBUG|CRITICAL)\s+")
        if not log_header.match(block[0]) or any(log_header.match(line) for line in block[1:]):raise ValueError("multiple log entries")
        matches=[key for key in identifiers if re.search(rb"(?<![A-Za-z0-9_-])"+re.escape(key.encode())+rb"(?![A-Za-z0-9_-])",block[0])]
        if matches and victim["actor_id"].encode() in raw and victim["replica_id"].encode() in raw and b"ActorDiedError" in raw:
            out.append(dict(source=name,entry_line=r["start_line"],line_count=len(block),matched_ids=matches,sha256=r["line_sha256"]))
    return out


def audit(folder, target_path=None, model_path=None, freeze_path=None):
    import shlex,subprocess
    source=json.loads((folder/"ingress-fault-entry-lines.json").read_bytes())
    target=json.loads((target_path or folder/"after-handoff/handoff/mixed-target.json").read_bytes())
    live=json.loads((model_path or folder/"operate_dual-status.json").read_bytes())
    freeze=json.loads((freeze_path or folder/"operate_mixed-freeze.json").read_bytes())["result"]
    if target["model_job"]!=source["model"] or source["model"]!=live["job"] or source["study"]!=freeze["run"]:
        raise ValueError("scope mismatch")
    ids=source["requests"]
    if not all(re.fullmatch("[A-Za-z0-9_-]{1,160}",x) for x in ids):raise ValueError("unexpected request identity")
    ssh=["ssh","-o","BatchMode=yes","-o","LogLevel=ERROR","npc-tohk-209"]
    kube=["kubectl","-n","coder-workspaces"]
    def remote(args,data=None):
        return subprocess.run(ssh+[shlex.join(kube+args)],input=data,text=True,capture_output=True,check=True).stdout
    pods=json.loads(remote(["get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"]))["items"]
    current={p["status"]["podIP"]:p for p in pods if p["status"]["phase"]=="Running" and not p["metadata"].get("deletionTimestamp")}
    messages=[]
    for n in source["readbacks"]:
        records=[r for r in n["records"] if r["ids_in_entry_header"] and r["actor_in_same_entry"] and r["replica_in_same_entry"]]
        if not records:continue
        ip=target["node_ips"][n["node"]];pod=current[ip]
        worker="ray-head" if pod["metadata"]["labels"]["ray.io/node-type"]=="head" else "ray-worker"
        msg=remote(["exec","-i",pod["metadata"]["name"],"-c",worker,"--","python","-","--worker",freeze["private_run"],live["application"],
                    ip,json.dumps(source["victim"]),json.dumps(ids),json.dumps(records)],Path(__file__).read_text())
        for proof in json.loads(msg):messages.append(dict(node=n["node"],**proof))
    return dict(model_job=source["model"],study=source["study"],application=live["application"],victim=source["victim"],
                class_actor_error_same_entry=bool(messages),messages=messages)


if __name__=="__main__":
    if sys.argv[1:2]==["--worker"]:
        print(json.dumps(entries(*sys.argv[2:5],*(json.loads(x) for x in sys.argv[5:]))))
    else:
        import argparse
        cli=argparse.ArgumentParser(description=__doc__)
        cli.add_argument("folder",type=Path)
        for name in ("target","model","freeze"): cli.add_argument("--"+name,type=Path)
        args=cli.parse_args()
        result=audit(args.folder,args.target,args.model,args.freeze)
        print(json.dumps(result,indent=2))
        raise SystemExit(0 if result["messages"] else 2)
