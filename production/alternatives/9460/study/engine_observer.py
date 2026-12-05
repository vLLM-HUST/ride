"""Side-channel queue/cache observations from an already-running model. No Serve or engine writes."""
import argparse
import concurrent.futures
import gzip
import fcntl
import json
import os
from pathlib import Path
import re
import time
from urllib.request import ProxyHandler, build_opener

from bridge import ARTIFACT,BASE,VARIANT,check,current,get,private,read

STATS=re.compile(r"Running:\s*\d+ reqs|Waiting:\s*\d+ reqs|Prefix cache hit rate:\s*[\d.]+%|KV cache usage:\s*[\d.]+%",re.I)
METRICS=re.compile(r"^(?:ray_)?(?:ride_)?vllm[:_](?:num_requests_(?:running|waiting)|sampled_at_seconds|kv_cache_usage_perc|prefix_cache_(?:hits|queries)(?:_total)?|request_success(?:_total)?)$")
SERVE={"ray_serve_deployment_request_counter","ray_serve_deployment_request_counter_total",
       "ray_serve_deployment_processing_latency_ms_count"}


def lines_for(rows,base,cursors):
    """Exact Ray worker log names, bounded incremental reads and only allowlisted numeric source excerpts."""
    import socket
    result=[];updated={}
    for r in rows:
        rid=r["replica_id"];pid=r["pid"];worker=r["worker_id"]
        if not re.fullmatch("[a-f0-9]{56}",worker) or type(pid)!=int:continue
        for ext in ("err","out"):
            for p in Path(base).glob(f"worker-{worker}-*-{pid}.{ext}"):
                if p.is_symlink() or not p.is_file():continue
                key=p.name;stat=p.stat()
                inode,offset=cursors.get(key,[stat.st_ino,0])
                if inode!=stat.st_ino or offset>stat.st_size:offset=0
                end=stat.st_size
                skipped=max(0,end-offset-1048576)
                with p.open("rb") as f:
                    f.seek(offset+skipped)
                    for line in iter(f.readline,b""):
                        if f.tell()>end+1:break
                        text=line.decode(errors="replace")
                        matches=STATS.findall(text)
                        if matches:
                            stamp=re.search(r"\b\d\d-\d\d \d\d:\d\d:\d\d(?:[.,]\d+)?",text)
                            result.append(dict(replica=rid,file=key,offset=f.tell()-len(line),timestamp=stamp[0] if stamp else None,
                                               fields=matches))
                updated[key]=[stat.st_ino,end]
                if skipped:result.append(dict(replica=rid,file=key,skipped_bytes=skipped))
    return dict(pod=socket.gethostname(),fields=result,cursors=updated)


def samples(text,replicas):
    from prometheus_client.parser import text_string_to_metric_families
    allowed={r["replica_id"]:r for r in replicas}
    values=[]
    for line in text.splitlines():
        name=line.split("{",1)[0]
        if not (METRICS.fullmatch(name) or name in SERVE):continue
        for family in text_string_to_metric_families(line):
            for value in family.samples:
                rid=value.labels.get("ReplicaId") or value.labels.get("replica")
                if rid not in allowed or value.labels.get("WorkerId")!=allowed[rid]["worker_id"]:continue
                values.append(dict(metric=value.name,replica=rid,raw=line))
    return values


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--expected-run",required=True);p.add_argument("--expected-runtime",required=True)
    p.add_argument("--period",type=int,default=20);p.add_argument("--read-only-check-app")
    a=p.parse_args()
    active,token=current(a.expected_run)
    home=private(ARTIFACT/active["run"])
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    prefix="/tmp/r9460-"+active["run"][-8:]+"/ray/session_latest/logs"
    if not a.read_only_check_app:
        while not (home/"handoff.json").exists():time.sleep(10)
        check(read(home/"handoff.json")==dict(run=active["run"],runtime=a.expected_runtime,variant=VARIANT),"unrelated handoff")
    if not a.read_only_check_app:
        lock=(home/"engine-observer.lock").open("a")
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    ray.init(address=active["gcs"],logging_level="ERROR")
    ray.cloudpickle.register_pickle_by_value(__import__(lines_for.__module__))
    reader=ray.remote(num_cpus=0,max_retries=0)(lines_for)
    nodes={n["NodeID"]:n for n in ray.nodes() if n["Alive"]}
    cp=home/"engine-observer-cursors.json"
    cursors=read(cp) if cp.exists() and not a.read_only_check_app else {}
    def fetch(address):
        with build_opener(ProxyHandler({})).open(address,timeout=5) as response:
            return response.read().decode()
    destination=home/"engine-timeline.jsonl.gz"
    while True:
        begin=time.time();row=dict(observed=begin,run=a.expected_run,runtime=a.expected_runtime,replicas=[],observations={},errors=[])
        try:
            if not a.read_only_check_app and (home/"stock-controls/completed.json").exists():break
            apps=get(active["dashboard"]+"/api/serve/applications/",token)["applications"]
            for app,detail in apps.items():
                if a.read_only_check_app and app!=a.read_only_check_app:continue
                if not a.read_only_check_app and not app.startswith(("myc-ride-9460-p6-","ride-v01-9460-p6")):continue
                for dep,desc in detail["deployments"].items():
                    if not dep.startswith("LLMServer:"):continue
                    for raw in desc["replicas"]:
                        if raw.get("worker_id") and raw["state"]=="RUNNING":
                            row["replicas"].append(dict(application=app,deployment=dep,**{k:raw[k] for k in
                                 ("node_id","node_ip","pid","worker_id","actor_id","replica_id")}))
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                pending={}
                for node in {r["node_id"] for r in row["replicas"]}:
                    rs=[r for r in row["replicas"] if r["node_id"]==node]
                    n=nodes[node];check(all(r["node_ip"]==n["NodeManagerAddress"] for r in rs),"node identity changed")
                    url=f"http://{n['NodeManagerAddress']}:{n['MetricsExportPort']}/metrics"
                    ref=reader.options(scheduling_strategy=NodeAffinitySchedulingStrategy(node,False)).remote(rs,prefix,cursors)
                    pending[node]=(rs,url,pool.submit(fetch,url),ref)
                for node,(rs,url,f,ref) in pending.items():
                    obs=row["observations"][node]=dict(source=url,metrics=[],log_stats=[])
                    try:obs["metrics"]=samples(f.result(),rs)
                    except Exception as err:obs["metrics_error"]=type(err).__name__
                    try:
                        logs=ray.get(ref,timeout=8);obs["pod"]=logs["pod"];obs["log_stats"]=logs["fields"]
                        obs["matched_worker_files"]=list(logs["cursors"]);cursors.update(logs["cursors"])
                    except Exception as err:obs["log_error"]=type(err).__name__
                    for r in rs:
                        names={v["metric"] for v in obs["metrics"] if v["replica"]==r["replica_id"]}
                        r["unobserved_series"]=[k for k,match in {
                            "running":"num_requests_running","waiting":"num_requests_waiting",
                            "kv_cache_utilization":"kv_cache_usage_perc","prefix_hits":"prefix_cache_hits",
                            "prefix_queries":"prefix_cache_queries","engine_success":"request_success",
                            "serve_handled":"serve_deployment_request_counter"
                        }.items() if not any(match in n for n in names)]
        except Exception as err:row["errors"].append(type(err).__name__)
        row["finished"]=time.time()
        if a.read_only_check_app:
            print(json.dumps(row,sort_keys=True));return
        with gzip.open(destination,"at") as f:f.write(json.dumps(row,separators=(",",":"))+"\n")
        tmp=cp.with_suffix(".tmp");tmp.write_text(json.dumps(cursors));os.replace(tmp,cp)
        time.sleep(max(1,a.period-(time.time()-begin)))


if __name__=="__main__":
    os.umask(0o077)
    main()
