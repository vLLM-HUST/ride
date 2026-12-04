"""Qualify the Request Mod after Ray has evicted the initialization-only cache gauge."""
import hashlib
import json
from pathlib import Path
import re
import time

from hooks import wait_until
from measure import check


def expired_gauge(observation):
    import ray
    import httpx
    from prometheus_client.parser import text_string_to_metric_families
    nodes={n["NodeID"]:(n["NodeManagerAddress"],n["MetricsExportPort"]) for n in ray.nodes() if n["Alive"]}
    entries={}
    with httpx.Client(timeout=8,trust_env=False) as http:
        for identity in observation["replicas"]:
            ip,port=nodes[identity["node_id"]]
            res=http.get(f"http://{ip}:{port}/metrics")
            res.raise_for_status()
            names={s.name for family in text_string_to_metric_families(res.text) for s in family.samples
                   if s.labels.get("ReplicaId")==identity["replica_id"] and s.labels.get("WorkerId")==identity["worker_id"]}
            if "ray_vllm_cache_config_info" in names:return None
            dynamic={"ray_vllm_num_requests_running","ray_vllm_num_requests_waiting","ray_vllm_kv_cache_usage_perc"}
            if not dynamic<=names:return None
            entries[identity["replica_id"]]=dict(worker=identity["worker_id"],node=identity["node_id"],
                    exporter_sha256=hashlib.sha256(res.content).hexdigest(),dynamic=sorted(dynamic),static_gauge_present=False)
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


def surviving_snapshot(peer,member,metrics):
    from request_precheck import valid_observation
    def observe():
        sample=valid_observation(peer.get("/status"),member,metrics)
        if not sample:return None
        readback=expired_gauge(sample)
        if not readback:return None
        return sample,dict(readback,engine_records=bound_records(sample,metrics))
    return wait_until(observe,120)
