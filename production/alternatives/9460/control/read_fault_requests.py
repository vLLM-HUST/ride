"""Match interrupted client calls to exact killed/surviving replica logs without exporting prompts."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re


def inspect(node, replicas, identifiers):
    import ray
    from ray._private.worker import _global_node
    if ray.get_runtime_context().get_node_id()!=node:
        raise ValueError("unbound Ray worker")
    logs=Path(_global_node.get_session_dir_path())/"logs"
    result=[]
    for replica in replicas:
        rid,pid=replica["replica_id"],replica["pid"]
        if not re.fullmatch("[a-zA-Z0-9_-]+",rid) or not isinstance(pid,int) or pid<=0:
            raise ValueError("invalid replica identity")
        paths=set(logs.glob(f"worker-*-{pid}.out*")) | set(logs.glob(f"worker-*-{pid}.err*"))
        paths.update((logs/"serve").rglob("*"+rid+"*"))
        files=[]
        matches=[]
        for path in sorted(paths):
            if path.is_symlink() or not path.is_file() or path.suffix==".gz":continue
            name=str(path.relative_to(logs))
            files.append(name)
            with path.open("rb") as f:
                for line,raw in enumerate(f,1):
                    data=raw.decode(errors="replace")
                    for identifier in identifiers:
                        if not re.search(r"(?<![a-zA-Z0-9_])"+re.escape(identifier)+r"(?![a-zA-Z0-9_])",data):continue
                        kind="id_in_replica_log"
                        if re.search(r"(?:Received|Added) request",data):kind="engine_received_or_added"
                        elif "HANDLE" in data:kind="ray_handle"
                        matches.append(dict(id=identifier,path=name,line=line,line_sha256=hashlib.sha256(raw).hexdigest(),kind=kind))
        result.append(dict(replica=replica,scanned=files,matches=matches))
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for k in ("generation","study","model-job"):parser.add_argument("--"+k,required=True)
    args=parser.parse_args()
    base=Path("/workspace/home/ride-production-260")
    active=json.loads((base/"active.json").read_bytes())
    if active["run"]!=args.generation or not re.fullmatch(r"prod-[0-9a-f]{16}",args.study):raise ValueError("wrong run")
    campaign=base/"mixed-study"/active["run"]/args.study
    ready=json.loads((campaign/args.study/"ready.json").read_bytes())
    if ready["run"]!=args.study or ready["job"]!=args.model_job:raise ValueError("wrong model Job")
    out=campaign/"study/mixed-run"
    effects=[json.loads(l) for l in (out/"effects.jsonl").read_text().splitlines()]
    effect,=[x for x in effects if x["operation"]=="replica.replace"]
    victim=effect["effect"]["killed_actor_id"]
    start=json.loads((out/"traffic/run.json").read_bytes())["started_unix"]
    rows=[json.loads(l) for l in (out/"traffic/requests.jsonl").read_text().splitlines()]
    # Use the action's exact window. A time match is a search input, never proof of the victim.
    controls=[r for r in rows if r["outcome"]=="ok" and r["last_token"] is not None
              and 0<=effect["start"]-start-r["last_token"]<=8][-4:]
    rows=[r for r in rows if r["outcome"]!="ok" and r["first_token"] is not None and
          effect["start"]-start<=r["last_token"]<=effect["end"]-start]
    ids={v for r in [*rows,*controls] for v in (r["request_id"],r.get("response_id"),r.get("response_request_id")) if v}
    if not all(isinstance(v,str) and re.fullmatch(r"[0-9A-Za-z_-]{1,160}",v) for v in ids):raise ValueError("unexpected ID")
    os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=Path(active["token_file"]).read_text().strip(),RAY_ADDRESS=active["gcs"])
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    ray.init(address=active["gcs"],logging_level="ERROR")
    if ray.get_runtime_context().gcs_address!=active["gcs"]:raise ValueError("wrong cluster")
    grouped={}
    for r in effect["effect"]["before"]["replicas"]:
        grouped.setdefault(r["node_id"],[]).append(r)
    worker=ray.remote(num_cpus=0,max_retries=0)(inspect)
    result=ray.get([worker.options(scheduling_strategy=NodeAffinitySchedulingStrategy(node,False)).remote(node,replicas,sorted(ids))
                    for node,replicas in grouped.items()])
    print(json.dumps(dict(study=args.study,job=args.model_job,killed_actor=victim,requests=rows,successful_controls=controls,
                          replica_logs=[item for group in result for item in group]),indent=2))


if __name__=="__main__":
    main()
