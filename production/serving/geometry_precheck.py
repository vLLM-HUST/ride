"""Qualify the Request Mod after Ray has evicted the initialization-only cache gauge."""
import hashlib
import json
import math
from pathlib import Path
import re
import time

from hooks import wait_until
from measure import check


def samples_for_replica(text,identity,heartbeat):
    from prometheus_client.parser import text_string_to_metric_families
    names=("num_requests_running","num_requests_waiting","kv_cache_usage_perc")
    prefix="ray_ride_vllm_" if heartbeat else "ray_vllm_"
    required={prefix+n for n in names}
    timestamp_name=prefix+"sampled_at_seconds"
    if heartbeat:required.add(timestamp_name)
    found={}
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            if sample.labels.get("ReplicaId")!=identity["replica_id"] or sample.labels.get("WorkerId")!=identity["worker_id"]:
                continue
            if sample.name=="ray_vllm_cache_config_info":return None
            if sample.name in required:
                check(sample.name not in found,"duplicate metric for a Ready replica")
                found[sample.name]=sample.value
    if set(found)!=required:return None
    check(all(math.isfinite(v) and v>=0 for v in found.values()) and found[prefix+names[2]]<=1 and
          all(found[prefix+n].is_integer() for n in names[:2]),"invalid native engine metric")
    if heartbeat and not 0<=time.time()-found[timestamp_name]<=30:return None
    return found


def expired_gauge(observation,heartbeat):
    import ray
    import httpx
    nodes={n["NodeID"]:(n["NodeManagerAddress"],n["MetricsExportPort"]) for n in ray.nodes() if n["Alive"]}
    entries={}
    with httpx.Client(timeout=8,trust_env=False) as http:
        for identity in observation["replicas"]:
            ip,port=nodes[identity["node_id"]]
            res=http.get(f"http://{ip}:{port}/metrics")
            res.raise_for_status()
            values=samples_for_replica(res.text,identity,heartbeat)
            if not values:return None
            entries[identity["replica_id"]]=dict(worker=identity["worker_id"],node=identity["node_id"],
                    exporter_sha256=hashlib.sha256(res.content).hexdigest(),dynamic=values,static_gauge_present=False)
    check(entries,"no real Ready replica for geometry qualification")
    return dict(utc_unix=time.time(),replicas=entries)


def bound_records(sample,metrics):
    check(sample.get("geometry_source")=="engine-init-record","missing native engine initialization record")
    records={}
    for identity in sample["replicas"]:
        actor=identity["actor_id"];worker=identity["worker_id"]
        check(all(re.fullmatch("[0-9a-f]{16,64}",v) for v in (actor,worker)),"invalid Ray process identity")
        path=Path(metrics["geometry_dir"])/(actor+"-"+worker+".json")
        check(path.is_file() and path.resolve()==path,"invalid geometry artifact")
        raw=path.read_bytes()
        row=json.loads(raw)
        check(row["schema"]=="ride.engine-kv-geometry/v1" and all(row[k]==metrics[k] for k in ("application","deployment","model"))
              and all(row[k]==identity[k] for k in ("actor_id","worker_id","node_id","pid","replica_id","block_size","num_gpu_blocks"))
              and all(type(row[k]) is int and row[k]>0 for k in ("block_size","num_gpu_blocks")),"engine geometry or process changed")
        records[identity["replica_id"]]=dict(sha256=hashlib.sha256(raw).hexdigest(),capacity=row["block_size"]*row["num_gpu_blocks"],record=row)
    check(records and sum(r["capacity"] for r in records.values())==sample["kv_capacity_tokens"],"geometry capacity mismatch")
    return records


def surviving_snapshot(peer,member,metrics,heartbeat=False):
    from request_precheck import valid_observation
    first={}
    def observe():
        sample=valid_observation(peer.get("/status"),member,metrics)
        if not sample:return None
        readback=expired_gauge(sample,heartbeat)
        if not readback:return None
        if heartbeat:
            times={rid:state["dynamic"]["ray_ride_vllm_sampled_at_seconds"] for rid,state in readback["replicas"].items()}
            if not first:
                first.update(times)
                return None
            check(times.keys()==first.keys(),"engine replicas changed while observing the idle sampler")
            if not all(t>first[rid] for rid,t in times.items()):return None
            readback["previous_sample_timestamps"]=first
        return sample,dict(readback,engine_records=bound_records(sample,metrics))
    return wait_until(observe,120)
