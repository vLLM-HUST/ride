"""Join the capacity action to a newly created real replica and its completed multi-turn requests."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys


def worker(spec):
    session=Path("/tmp/r9460-"+spec["generation"][-8:]+"/ray/session_latest/logs/serve")
    path=session/spec["filename"]
    if path.parent!=session or path.is_symlink() or not path.is_file():
        raise ValueError("unsafe scoped access-log path")
    wanted={r["line"]:r for r in spec["matches"]}
    result=[]
    with path.open("rb") as src:
        for lineno,raw in enumerate(src,1):
            if lineno not in wanted:
                continue
            entry=wanted[lineno]
            digest=hashlib.sha256(raw).hexdigest()
            pattern=(r"INFO [0-9-]+ [0-9:,]+ "+re.escape(spec["application"]+"_"+spec["deployment"])+
                     " "+re.escape(spec["replica"])+" "+re.escape(entry["id"])+r" -- CALL chat OK ([0-9.]+)ms")
            match=re.fullmatch(pattern,raw.decode().strip())
            if not match or digest!=entry["line_sha256"]:
                raise ValueError("raw log does not prove this chat completed on this replica")
            result.append(dict(returned_http_id=entry["id"],line=lineno,sha256=digest,replica_milliseconds=float(match[1])))
    if len(result)!=len(wanted):raise ValueError("missing access-log line")
    return result


def run(folder):
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"control"))
    from operate import KUBE,invoke
    def rows(p):
        return [json.loads(r) for r in (folder/p).read_bytes().splitlines()]
    effect,=[r["effect"] for r in rows("completed-workload/mixed-run/effects.jsonl") if r["operation"]=="capacity.up"]
    action=effect["receipt"]
    before,after=effect["before"],effect["after"]
    if not (before["target"]==before["ready"]==1 and after["target"]==after["ready"]==2 and
            action["result"]["before"]==before and action["result"]["target"]==2 and
            action["result"]["status"]=="ACCEPTED"):
        raise ValueError("scale receipt does not match the before/after states")
    old={r["actor_id"] for r in before["replicas"]}
    new,=[r for r in after["replicas"] if r["actor_id"] not in old and r["state"]=="RUNNING"]
    evidence=json.loads((folder/"fault-request-log-correlation.json").read_bytes())
    group,=[r for r in evidence["replica_logs"] if r["replica"]==new]
    requests={r["response_request_id"]:r for r in rows("completed-workload/mixed-run/traffic/requests.jsonl")
              if r["outcome"]=="ok" and r["saw_done"] and r["saw_usage"] and r["output_tokens"]>0}
    programs={r["program_id"]:r for r in rows("completed-workload/mixed-run/traffic/programs.jsonl") if r["kind"]=="program"}
    filename="replica_"+after["application"]+"_"+after["deployment"].replace(":","_")+"_"+new["replica_id"]+".log"
    hits=[r for r in group["matches"] if r["path"]=="serve/"+filename and r["id"] in requests
          and requests[r["id"]]["program_id"] in programs and requests[r["id"]]["response_id"]=="chatcmpl-"+r["id"]]
    if not hits:raise ValueError("no completed Program call on the new replica")
    pods=json.loads(invoke(KUBE+["get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"]).stdout)
    pod,=[p for p in pods["items"] if p["status"]["podIP"]==new["node_ip"] and p["status"]["phase"]=="Running"]
    config=json.loads((folder/"completed-workload/mixed-target.json").read_bytes())
    if config["application"]!=after["application"] or config["model_job"]!=evidence["job"]:raise ValueError("model owner mismatch")
    task=dict(generation=config["private_run"],application=after["application"],deployment=after["deployment"],
              replica=new["replica_id"],filename=filename,matches=hits)
    role="ray-head" if pod["metadata"]["labels"]["ray.io/node-type"]=="head" else "ray-worker"
    raw=invoke(KUBE+["exec","-i",pod["metadata"]["name"],"-c",role,"--","python","-","--worker",json.dumps(task)],
               Path(__file__).read_bytes()).stdout
    observed=json.loads(raw)
    for item in observed:
        row=requests[item["returned_http_id"]]
        item.update(program_id=row["program_id"],turn=row["round"],client_request_id=row["request_id"],
                    sse_id=row["response_id"],output_tokens=row["output_tokens"])
    return dict(application=after["application"],deployment=after["deployment"],model_job=config["model_job"],scope=config["scope"],
                operation_id=action["operation_id"],receipt_owner=action["owner_id"],resource_version=action["resource_version"],
                old_replica_ids=sorted(r["replica_id"] for r in before["replicas"]),new_replica=new,
                path=filename,joins=observed)


if __name__=="__main__":
    if sys.argv[1:2]==["--worker"]:
        print(json.dumps(worker(json.loads(sys.argv[2]))))
    else:
        parser=argparse.ArgumentParser(description=__doc__);parser.add_argument("folder",type=Path)
        print(json.dumps(run(parser.parse_args().folder),indent=2))
