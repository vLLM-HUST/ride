"""Search exact Serve ingress/proxy log entries for returned stream IDs and the injected actor."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re


def inspect(application, identifiers, victim_id, replica_id):
    import ray
    from ray._private.worker import _global_node
    base=Path(_global_node.get_session_dir_path())/"logs/serve"
    found=[]
    scanned=[]
    # On this private Ray cluster the scoped ingress owns this application. Proxy
    # files are node-local; retain an entry only when it contains our exact ID.
    files=set(base.glob("replica_"+application+"_OpenAiIngress_*.log*"))
    files.update(base.glob("proxy_*.log*"))
    for target in sorted(files):
        if target.is_symlink() or not target.is_file() or target.suffix==".gz":continue
        scanned.append(target.name)
        def save(block,start):
            if not block:return
            text=b"".join(block).decode(errors="replace")
            keys=[i for i in identifiers if i in text]
            if not keys:return
            markers=[]
            for index,line in enumerate(block):
                decoded=line.decode(errors="replace")
                hits=[i for i in keys if i in decoded]
                if hits or victim_id in decoded or replica_id in decoded or "ActorDiedError" in decoded:
                    markers.append(dict(line=start+index,ids=hits,injected_actor=victim_id in decoded,
                                        injected_replica=replica_id in decoded,actor_died="ActorDiedError" in decoded))
            found.append(dict(path=target.name,start_line=start,lines=len(block),ids=keys,markers=markers,
                              ids_in_entry_header=[i for i in keys if i in block[0].decode(errors="replace")],
                              actor_in_same_entry=victim_id in text,replica_in_same_entry=replica_id in text,
                              exception_types=sorted(set(re.findall(r"\b(?:ActorDiedError|RayActorError|RayTaskError|CancelledError|EndOfStream|ClientDisconnect|RuntimeError|RayServeException)\b",text))),
                              line_sha256=hashlib.sha256(b"".join(block)).hexdigest()))
        with target.open("rb") as f:
            start=1;block=[]
            for i,line in enumerate(f,1):
                if re.match(rb"^(?:INFO|ERROR|WARNING|DEBUG|CRITICAL)\s+",line):
                    save(block,start)
                    start=i;block=[]
                block.append(line)
            save(block,start)
    return dict(node=ray.get_runtime_context().get_node_id(),scanned=scanned,records=found)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for arg in ("generation","study","model-job"):p.add_argument("--"+arg,required=True)
    args=p.parse_args()
    base=Path("/workspace/home/ride-production-260")
    active=json.loads((base/"active.json").read_bytes())
    if active["run"]!=args.generation or not re.fullmatch("prod-[a-f0-9]{16}",args.study):raise ValueError("wrong Ray generation")
    scoped=base/"mixed-study"/active["run"]/args.study
    ready=json.loads((scoped/args.study/"ready.json").read_bytes())
    if ready["job"]!=args.model_job or ready["run"]!=args.study:raise ValueError("wrong model")
    source=scoped/"study/mixed-run"
    effects=[r["effect"] for s in (source/"effects.jsonl").read_text().splitlines() if (r:=json.loads(s))["operation"]=="replica.replace"]
    effect,=effects
    victim,=[r for r in effect["before"]["replicas"] if r["actor_id"]==effect["killed_actor_id"]]
    rows=[r for s in (source/"traffic/requests.jsonl").read_text().splitlines()
          if (r:=json.loads(s))["outcome"]!="ok" and r.get("first_token") is not None]
    identifiers=sorted({v for r in rows for v in (r["request_id"],r.get("response_request_id"),r.get("response_id")) if v})
    if not all(re.fullmatch("[a-zA-Z0-9_-]{1,160}",i) for i in identifiers):raise ValueError("unexpected ID")
    os.environ.update(RAY_ADDRESS=active["gcs"],RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=Path(active["token_file"]).read_text().strip())
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    ray.init(address=active["gcs"],logging_level="ERROR")
    if ray.get_runtime_context().gcs_address!=active["gcs"] or ray.__version__!="2.60.0":raise ValueError("wrong runtime")
    nodes=[n["NodeID"] for n in ray.nodes() if n["Alive"] and n["Resources"].get("ride9460")==1]
    if len(nodes)!=4:raise ValueError("wrong private cluster nodes")
    task=ray.remote(num_cpus=0,max_retries=0)(inspect)
    evidence=ray.get([task.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n,False)).remote(
        ready["application"],identifiers,victim["actor_id"],victim["replica_id"]) for n in nodes])
    print(json.dumps(dict(model=args.model_job,study=args.study,victim=victim,requests=identifiers,readbacks=evidence),indent=2))


if __name__=="__main__":
    main()
