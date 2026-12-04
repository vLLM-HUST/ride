"""Sample the registered Request Mod, Dashboard and per-worker vLLM exporter at one-second intervals around frozen transitions."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import time
from urllib.request import build_opener,ProxyHandler,Request

from prometheus_client.parser import text_string_to_metric_families


def main():
    parser=argparse.ArgumentParser()
    for key in ("generation","study","job"):parser.add_argument("--"+key,required=True)
    parser.add_argument("--transitions",nargs="+",choices=["capacity.up","replica.replace","capacity.down"],required=True)
    parser.add_argument("--snapshot-once",action="store_true")
    args=parser.parse_args()
    base=Path("/workspace/home/ride-production-260")
    active=json.loads((base/"active.json").read_bytes())
    if active["run"]!=args.generation:raise ValueError("Different private generation")
    campaign=base/"mixed-study"/args.generation/args.study
    ready=json.loads((campaign/args.study/"ready.json").read_bytes())
    if ready["job"]!=args.job or ready["run"]!=args.study:raise ValueError("Different model")
    c=json.loads((campaign/"study/operator.json").read_bytes())
    begin=json.loads((campaign/"study/mixed-run/traffic/run.json").read_bytes())["started_unix"]
    hooks={name:offset for offset,name in json.loads((campaign/"study/mixed-plan.json").read_bytes())["hooks"]}
    key=Path(active["token_file"]).read_text().strip()
    def get(url,*,dashboard=False):
        opener=build_opener(ProxyHandler({}))
        headers={"Authorization":"Bearer "+key} if dashboard else {}
        with opener.open(Request(url,headers=headers),timeout=2) as res:return res.read()
    assert c["request_endpoint"]=="http://127.0.0.1:18701" and c["dashboard"]=="http://127.0.0.1:18675"
    ctl=json.loads(get(c["request_endpoint"]+"/identity"))
    if ctl["id"]!=c["controller_jobs"]["request"]["id"] or ctl["configuration_sha256"]!=c["controller_jobs"]["request"]["configuration_sha256"]:
        raise ValueError("Different Request Mod")
    import os
    os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=key,RAY_ADDRESS=active["gcs"])
    import ray
    ray.init(address=active["gcs"],logging_level="ERROR")
    if ray.get_runtime_context().gcs_address!=active["gcs"] or ray.__version__!="2.60.0":raise ValueError("Different Ray cluster")
    nodes={n["NodeID"]:(n["NodeManagerAddress"],n["MetricsExportPort"]) for n in ray.nodes() if n["Alive"]}
    tags={"ray_ride_vllm_"+name for name in ("sampled_at_seconds","num_requests_running","num_requests_waiting","kv_cache_usage_perc")}
    def metrics(r):
        ip,port=nodes[r["node_id"]]
        if ip!=r["node_ip"]:raise ValueError("Replica node changed")
        raw=get(f"http://{ip}:{port}/metrics").decode()
        relevant=[s for s in raw.splitlines() if s.split("{",1)[0] in tags]
        values={}
        for family in text_string_to_metric_families("\n".join(relevant)):
            for s in family.samples:
                if s.labels.get("ReplicaId")==r["replica_id"] and s.labels.get("WorkerId")==r["worker_id"]:
                    if s.name in values:raise ValueError("Ambiguous worker sample")
                    values[s.name]=s.value
        stamp=values.get("ray_ride_vllm_sampled_at_seconds")
        return dict(**r,gauges=values,age=time.time()-stamp if stamp else None)
    for event in args.transitions:
        window=hooks[event]
        duration=120 if event=="capacity.down" else 260
        if args.snapshot_once:window=time.time()-begin
        while time.time()<begin+window-5:time.sleep(max(0,min(3,begin+window-5-time.time())))
        while time.time()<=begin+window+duration:
            started=time.time();row=dict(unix=started,offset=started-begin,event=event)
            try:
                with ThreadPoolExecutor(2) as pool:
                    status=pool.submit(get,c["request_endpoint"]+"/status")
                    dash=pool.submit(get,c["dashboard"]+"/api/serve/applications/",dashboard=True)
                    status=json.loads(status.result())
                    dep=json.loads(dash.result())["applications"][ready["application"]]["deployments"][c["traffic_deployment"]]
                state=status["engine_metrics"][c["model_resource"]]
                observed=state.get("last_observation") or {}
                row.update(member=status["members"][c["model_resource"]]["phase"],telemetry_healthy=state["healthy"],
                           telemetry_error=state.get("error"),effective_replicas=[r["replica_id"] for r in observed.get("replicas",[])],
                           n_running=status["active_requests"],n_waiting=status["waiting_requests"],unknown=status["unknown_requests"],
                           replica_true_target=dep["target_num_replicas"])
                replicas=[{k:r.get(k) for k in ("replica_id","actor_id","worker_id","node_id","node_ip","state","pid")} for r in dep["replicas"]]
                row["dashboard"]=replicas
                running=[r for r in replicas if r["state"]=="RUNNING"]
                with ThreadPoolExecutor(max_workers=4) as pool:row["engine"]=list(pool.map(metrics,running))
            except Exception as e:
                row["observation_error"]=type(e).__name__+": "+str(e)[:180]
            print(json.dumps(row),flush=True)
            if args.snapshot_once:return
            time.sleep(max(0,started+1-time.time()))


if __name__=="__main__":main()
