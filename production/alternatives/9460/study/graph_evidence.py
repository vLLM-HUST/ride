"""Verify ACLGraph startup/replay records and two generations on the exact stock model replica."""
import hashlib
from pathlib import Path
import re
import sys


def _require(test, message):
    if not test:
        raise ValueError(message)


def collect(logs, app, deployment, replica, worker, pid, request_ids):
    """Extract allowlisted fields only. Never export arbitrary worker log content."""
    base=Path(logs).resolve(strict=True)
    cap=re.compile(rb"Graph capturing finished in ([\d.]+) secs, took ([\d.]+) GiB")
    replay=re.compile(rb"\bReplaying aclgraph\b")
    strip=re.compile(rb"\x1b\[[0-9;]*m")
    label=(app+"_"+deployment+" "+replica+" ").encode()
    members={identifier.encode():identifier for identifier in request_ids}
    indexes={"capture":[],"replay":[],"requests":{}}
    deployment_filename=deployment.replace(":","_").replace("/","_")
    serve_file=base/"serve"/f"replica_{app}_{deployment_filename}_{replica}.log"
    worker_files=[p for p in base.glob(f"worker-{worker}-*-{pid}.*")
                  if re.fullmatch(r"worker-"+re.escape(worker)+r"-[a-f0-9]+-"+str(pid)+r"\.(?:err|out)(?:\.\d+)?",p.name)]
    _require(worker_files and serve_file.is_file(),"specific worker or replica access file unavailable")
    for file in [*sorted(worker_files),serve_file]:
        _require(file.resolve()==file,"unexpected log symlink")
        with file.open("rb") as reader:
            for n,raw in enumerate(reader,1):
                line=strip.sub(b"",raw)
                where=dict(file=str(file.relative_to(base)),line=n,line_sha256=hashlib.sha256(raw).hexdigest())
                if file==serve_file:
                    if label not in line:continue
                    for key,identifier in members.items():
                        if label+key+b" -- CALL chat OK " in line or label+key+b" -- POST " in line and b" 200 " in line:
                            indexes["requests"].setdefault(identifier,[]).append(where)
                else:
                    m=cap.search(line)
                    if m:indexes["capture"].append(dict(**where,message=m[0].decode()))
                    if replay.search(line):indexes["replay"].append(dict(**where,message="Replaying aclgraph"))
    _require(indexes["capture"] and indexes["replay"],"capture or replay absent in exact worker log")
    _require(set(indexes["requests"])==set(request_ids),"successful request IDs not joined to this model replica")
    return indexes


def process_identity(_):
    import os
    import ray
    ctx=ray.get_runtime_context()
    return dict(actor=ctx.get_actor_id(),worker=ctx.get_worker_id(),node=ctx.get_node_id(),pid=os.getpid())


def verify(active, token, app, requests):
    import ray
    from bridge import get
    from ray.util.state import get_actor
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    _require(re.fullmatch(r"ride-9460-private-[a-f0-9]{12}",active["run"]),"unexpected private generation")
    _require(len(requests)==2 and {r["stream"] for r in requests}=={False,True} and all(
        r["status"]==200 and r["output"] and r["usage"]["completion_tokens"]>0 and
        re.fullmatch(r"[a-zA-Z0-9_-]{1,128}",r["id"]) for r in requests),"missing complete real model generations")
    ids=[r["id"] for r in requests]
    _require(len(set(ids))==2,"duplicate request identity")
    def model():
        item=get(active["dashboard"]+"/api/serve/applications/",token)["applications"][app]
        deployment,=[k for k in item["deployments"] if k.startswith("LLMServer:")]
        r,=item["deployments"][deployment]["replicas"]
        _require(r["state"]=="RUNNING","stock pilot requires one ready model replica")
        return item["last_deployed_time_s"],deployment,r
    epoch,deployment,r=model()
    actor=get_actor(r["actor_id"])
    _require(actor and actor.state=="ALIVE" and actor.pid==r["pid"] and actor.node_id==r["node_id"] and actor.ray_namespace=="serve",
             "model actor identity differs")
    context=ray.get_runtime_context()
    _require(context.gcs_address==active["gcs"],"wrong connected Ray generation")
    ray.cloudpickle.register_pickle_by_value(sys.modules[__name__])
    handle=ray.get_actor(actor.name,namespace=actor.ray_namespace)
    identity=ray.get(handle.__ray_call__.remote(process_identity),timeout=10)
    _require(identity["actor"]==r["actor_id"] and identity["node"]==actor.node_id and identity["pid"]==actor.pid and
             (not r.get("worker_id") or r["worker_id"]==identity["worker"]),"actor worker identity changed")
    read=ray.remote(num_cpus=0,max_retries=0)(collect).options(scheduling_strategy=NodeAffinitySchedulingStrategy(actor.node_id,False))
    ret=ray.get(read.remote("/tmp/r9460-"+active["run"][-8:]+"/ray/session_latest/logs",app,deployment,r["replica_id"],
                            identity["worker"],actor.pid,ids),timeout=30)
    epoch2,deployment2,r2=model()
    _require((epoch,deployment,r["actor_id"])==(epoch2,deployment2,r2["actor_id"]),"model replaced while collecting")
    return dict(application=app,deployment=deployment,epoch=epoch,replica=r["replica_id"],actor=r["actor_id"],node=actor.node_id,
                worker=identity["worker"],pid=actor.pid,records=ret,request_ids=ids,
                scope="One worker captured and entered replay; both successful request IDs reached this same replica. The one-time replay log has no per-request field.")
