"""Read a spec-bound 7B replica's OpenAI route and Ray node telemetry; never generate."""
import hashlib,json,re,sys
from datetime import datetime,timezone
from pathlib import Path
from urllib.request import build_opener,ProxyHandler
from urllib.error import HTTPError
from urllib.parse import urlsplit

def main():
    run,runtime,service=sys.argv[1:]
    if not re.fullmatch(r"ride-9460-private-[a-f0-9]{12}",run) or not re.fullmatch(r"ride-9460-control-[a-f0-9]{20}",runtime) or not re.fullmatch(r"ride-v01-9460-dual-qualification-[a-z0-9]+",service):
        raise ValueError("wrong owned runtime or service")
    base=Path("/workspace/home/ride-production-260")
    active=json.loads((base/"active.json").read_text())
    assert active["run"]==run and active["dashboard"]=="http://127.0.0.1:18675"
    owner=base/"control-state"/run/runtime/service
    config=json.loads((owner/"dual.json").read_bytes())
    model_job=json.loads((owner/"owner.json").read_text())["job"]
    token=(base/"management/ray.token").read_text().strip()
    opener=build_opener(ProxyHandler({}))
    from urllib.request import Request
    def get(path):
        with opener.open(Request(active["dashboard"]+path,headers={"Authorization":"Bearer "+token}),timeout=8) as res:return json.load(res)
    job=get("/api/jobs/"+model_job);app_id=service+"-"+job["job_id"]
    observed=get("/api/serve/applications/")["applications"][app_id]
    endpoint=config["endpoint"]
    assert urlsplit(endpoint).netloc=="127.0.0.1:18671" and urlsplit(endpoint).path==observed["route_prefix"]
    traffic=next(r for r in config["args"]["llm_configs"] if r["model_loading_config"]["model_id"]=="qwen-7b")
    deployment=observed["deployments"]["LLMServer:qwen-7b"]
    result=dict(utc=datetime.now(timezone.utc).isoformat(),run=run,model_job=model_job,app=app_id,
                log_engine_metrics=traffic["log_engine_metrics"],routes={},replicas=[])
    for suffix in ("/v1/models","/metrics"):
        try:
            with opener.open(endpoint+suffix,timeout=8) as res:result["routes"][suffix]=res.status
        except HTTPError as err:result["routes"][suffix]=err.code
    topology=json.loads((Path(active["scope"])/"topology.json").read_bytes())["nodes"]
    for r in deployment["replicas"]:
        if r["state"]!="RUNNING":continue
        assert r["node_ip"] in topology
        url=f"http://{r['node_ip']}:18386/metrics"
        with opener.open(url,timeout=8) as res:body=res.read();status=res.status
        names={"ray_vllm_kv_cache_usage_perc","ray_vllm_num_requests_running","ray_vllm_num_requests_waiting","ray_vllm_cache_config_info"}
        text=body.decode();matches={}
        for n in names:
            samples=[l for l in text.splitlines() if l.startswith(n+"{")]
            matches[n]=sum(('ReplicaId="'+r["replica_id"]+'"') in l for l in samples)
        result["replicas"].append(dict(identity={k:r[k] for k in ("replica_id","node_id","actor_id","node_ip","pid")},
              exporter=url,http=status,bytes=len(body),exporter_sha256=hashlib.sha256(body).hexdigest(),matching_series=matches))
    print(json.dumps(result,indent=2))

if __name__=="__main__":main()
