"""Read scoped replica logs while all measured replicas are still alive."""
import argparse
import json
from pathlib import Path
from measure import check, read, records, scoped, write


def serve_lines(application, deployment, replica_ids, request_ids):
    import ray
    from ray._private.worker import _global_node

    directory=Path(_global_node.get_session_dir_path())/"logs"
    lines=set()
    # Per-replica log files are sometimes below a nested deployment directory.
    # Ray also preserves the same per-process access line on stderr.
    paths=set()
    for replica,pid in replica_ids:
        paths.update((directory/"serve").rglob(f"*{replica}*"))
        paths.update(directory.glob(f"worker-*-{pid}.err"))
        paths.update(directory.glob(f"worker-*-{pid}.out"))
    marker=application+"_"+deployment+" "
    for path in paths:
        if not path.is_file():continue
        with path.open(errors="replace") as file:
            for line in file:
                if marker not in line:continue
                tokens=line.split(marker,1)[1].split()
                if len(tokens)>=3 and tokens[1] in request_ids and tokens[2]=="--":
                    lines.add(line.strip())
    return dict(node=ray.get_runtime_context().get_node_id(),logs=sorted(lines))


def collect(folder, address):
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

    if not ray.is_initialized():ray.init(address=address,logging_level="ERROR")
    meta=read(folder/"run.json"); state=read(folder/"before.json")
    check(state["application"]==meta["application"] and state["deployment"]==meta["deployment"],"wrong deployment")
    ids={r["request"] for r in records(folder/"requests.jsonl")}
    hosts={}
    for replica in state["replicas"]:
        hosts.setdefault(replica["node_id"],[]).append((replica["replica_id"],replica["pid"]))
    task=ray.remote(num_cpus=0,max_retries=0)(serve_lines)
    work=[task.options(scheduling_strategy=NodeAffinitySchedulingStrategy(node,False))
          .remote(meta["application"],meta["deployment"],replicas,ids) for node,replicas in hosts.items()]
    out=ray.get(work,timeout=90)
    check({r["node"] for r in out}==set(hosts),"incomplete node readback")
    write(folder/"replica-access.json",dict(servers=out))


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("folder",type=Path)
    parser.add_argument("--ray-address",default="auto")
    args=parser.parse_args()
    collect(scoped(args.folder),args.ray_address)
