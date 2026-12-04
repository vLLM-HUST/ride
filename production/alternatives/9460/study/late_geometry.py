"""Verify long-lived and newly recreated model actors with fresh dynamic engine samples."""
import hashlib
import json
import os
from pathlib import Path
import sys
import time
from bridge import HERE,MGMT,NAME,TOOLS,check,get,keep,read


def topology(active,token,ready):
    apps=get(active["dashboard"]+"/api/serve/applications/",token)["applications"]
    check(set(apps)=={ready["application"]},"different application in the private workspace")
    app=apps[ready["application"]]
    from model_deployments import at_route
    dep=at_route(apps,ready["application"],ready["endpoint"],[NAME])[NAME]
    block=app["deployments"][dep]
    check(app["external_scaler_enabled"] and block["target_num_replicas"]==1 and
          len(block["replicas"])==1 and block["replicas"][0]["state"]=="RUNNING","single Ready preflight replica required")
    return dep,app["last_deployed_time_s"],block["replicas"][0]


def observe_raw(ray,active,token,ready):
    from urllib.request import build_opener,ProxyHandler
    from prometheus_client.parser import text_string_to_metric_families
    dep,epoch,r=topology(active,token,ready)
    node,=[n for n in ray.nodes() if n["Alive"] and n["NodeID"]==r["node_id"]]
    check(node["NodeManagerAddress"]==r["node_ip"] and node["MetricsExportPort"]>0,"model/Ray node changed")
    url=f"http://{node['NodeManagerAddress']}:{node['MetricsExportPort']}/metrics"
    with build_opener(ProxyHandler({})).open(url,timeout=12) as response:
        data=response.read().decode()
    root=Path(ready["request_geometry_dir"])
    witness=root/(r["actor_id"]+"-"+r["worker_id"]+".json")
    check(witness.is_file() and not witness.is_symlink() and witness.stat().st_uid==os.getuid() and not witness.stat().st_mode&0o077,
          "no owned immutable geometry for this exact worker")
    record=read(witness)
    identity=dict(application=ready["application"],deployment=dep,model=NAME,**{key:r[key] for key in
                  ("replica_id","actor_id","worker_id","node_id","pid")})
    check(record["schema"]=="ride.engine-kv-geometry/v1" and all(record[k]==v for k,v in identity.items()) and
          all(type(record[v]) is int and record[v]>0 for v in ("block_size","num_gpu_blocks")),
          "geometry witness describes another worker or is incomplete")
    matching=[]
    candidate=ready["versions"]["request_mod"]
    native=("num_requests_running","num_requests_waiting","kv_cache_usage_perc")
    prefix="ray_ride_vllm_" if candidate.get("engine_sampler")=="replica-registry" else "ray_vllm_"
    required=[prefix+key for key in native]
    if candidate.get("engine_sampler"):required.append(prefix+"sampled_at_seconds")
    needed=dict.fromkeys([*required,"ray_vllm_cache_config_info"])
    for line in data.splitlines():
        if line.split("{",1)[0] not in needed:continue
        for family in text_string_to_metric_families(line):
            for sample in family.samples:
                if sample.labels.get("ReplicaId")==r["replica_id"] and sample.labels.get("WorkerId")==r["worker_id"]:
                    matching.append(line)
                    needed[sample.name]=sample.value
    dep2,epoch2,r2=topology(active,token,ready)
    check((dep,epoch,r["actor_id"])==(dep2,epoch2,r2["actor_id"]),"engine changed while sampling")
    return dict(sampled=time.time(),application=ready["application"],deployment=dep,epoch=epoch,replica=r,raw=sorted(matching),
                geometry=record,geometry_sha256=hashlib.sha256(witness.read_bytes()).hexdigest(),
                dynamic={k:v for k,v in needed.items() if k!="ray_vllm_cache_config_info"},static=needed["ray_vllm_cache_config_info"])


def delayed(active,token,ready,directory):
    import ray
    if not ray.is_initialized():ray.init(address=active["gcs"],ignore_reinit_error=True,logging_level="ERROR")
    sys.path.insert(0,str(TOOLS))
    directory.mkdir(mode=0o700,exist_ok=False)
    begin=observe_raw(ray,active,token,ready)
    keep(directory/"initial-exporter.json",begin)
    # Request Mod has not been registered yet. Wait beyond the observed one-minute exporter expiry.
    elapsed=time.monotonic()
    while time.monotonic()-elapsed<120:time.sleep(max(0,min(5,120-(time.monotonic()-elapsed))))
    late=observe_raw(ray,active,token,ready)
    check(begin["replica"]["actor_id"]==late["replica"]["actor_id"] and begin["geometry_sha256"]==late["geometry_sha256"] and all(v is not None for v in late["dynamic"].values()),
          "late telemetry is not from the original Ready engine")
    stamp="ray_ride_vllm_sampled_at_seconds"
    if stamp in late["dynamic"]:
        check(0<=late["sampled"]-late["dynamic"][stamp]<=20 and
              (begin["dynamic"].get(stamp) is None or late["dynamic"][stamp]>begin["dynamic"][stamp]),
              "idle worker engine registry sampling stopped")
    keep(directory/"late-exporter.json",late)
    return late


def replacement(active,token,ready,root,output,previous,model):
    import ray
    from ray.util.state import get_actor
    sys.path.insert(0,str(TOOLS))
    from capacity_arm import attest_request
    dep,epoch,old=topology(active,token,ready)
    check(old["actor_id"]==previous["replica"]["actor_id"],"late attach model already replaced")
    identity=get_actor(old["actor_id"])
    check(identity and identity.state=="ALIVE" and identity.ray_namespace=="serve" and identity.node_id==old["node_id"],"wrong Serve actor")
    handle=ray.get_actor(identity.name,namespace=identity.ray_namespace)
    check(handle._actor_id.hex()==old["actor_id"],"different named actor")
    ray.kill(handle,no_restart=True)
    end=time.monotonic()+900
    while True:
        try:
            d,e,r=topology(active,token,ready)
            if d==dep and e==epoch and all(r[k]!=old[k] for k in ("replica_id","worker_id","actor_id")):break
        except (ValueError,KeyError):pass
        check(time.monotonic()<end,"replacement did not become Ready")
        time.sleep(2)
    keep(output/"replacement.json",dict(before=old,after=r,epoch=epoch,application=ready["application"],deployment=dep))
    witness=delayed(active,token,ready,output/"replacement-engine")
    original=read(root/"setup-request-preflight/request-health.json")
    arm=read(root/"setup-request-preflight/arm.json")
    bound=dict(type="ray-serve-vllm",dashboard=active["dashboard"],gcs=active["gcs"],application=ready["application"],
               deployment=dep,model=NAME,geometry_dir=ready["request_geometry_dir"])
    if ready["versions"]["request_mod"].get("engine_sampler"):bound["engine_sampler"]=ready["versions"]["request_mod"]["engine_sampler"]
    sample_dir=output/"replaced-request";sample_dir.mkdir(mode=0o700)
    attest_request(arm["endpoint"],ready["endpoint"],model,sample_dir,bound,1,ready["versions"]["request_mod"])
    new=read(sample_dir/"request-health.json")
    a=original["samples"][-1]["replicas"];b=new["samples"][-1]["replicas"]
    def capacity(sample):return sample["geometry"]["block_size"]*sample["geometry"]["num_gpu_blocks"]
    check(original["samples"][-1]["engine"]["last_observation"]["kv_capacity_tokens"]==capacity(previous) and
          new["samples"][-1]["engine"]["last_observation"]["kv_capacity_tokens"]==capacity(witness),"actual engine capacity differs")
    check(len(a)==len(b)==1 and a[0]["worker_id"]==old["worker_id"] and b[0]["worker_id"]==r["worker_id"] and
          witness["replica"]["actor_id"]==r["actor_id"],"Request telemetry retained stale replica geometry")


def sse_drain_precheck(endpoint,model,scope,output):
    """Close the stream exactly at [DONE], then prove that the same Mod can drain."""
    import asyncio
    from ride.sdk import PeerClient,StateClient,make_action
    sys.path.insert(0,str(TOOLS))
    from request_precheck import completions
    from hooks import wait_until
    output.mkdir(mode=0o700)
    status=get(endpoint+"/status")
    check(status["unknown_requests"]==0 and status["active_requests"]==0 and status["active_programs"]==0,
          "Request operation already has unknown or in-flight work")
    keep(output/"before.json",status)
    async def load():
        return await asyncio.gather(*(completions(endpoint,NAME,"p6-sse-"+scope.name+"-"+str(i),output,"stream-"+str(i)) for i in range(8)))
    asyncio.run(load())
    # Let asynchronous finalizers complete, but never convert an unknown outcome into success.
    def settled():
        row=get(endpoint+"/status")
        if row["unknown_requests"]!=0:
            keep(output/"unknown.json",row)
            raise ValueError("successful SSE termination was recorded as unknown")
        return row if row["active_requests"]==row["waiting_requests"]==row["active_programs"]==0 else None
    keep(output/"settled.json",wait_until(settled,30))
    credential=(scope/"benchmark-credentials/request-preflight/request-writer").read_text().strip()
    client=StateClient(PeerClient(endpoint,token=credential,timeout=10))
    snapshot=client.observe_instance(model["id"])
    check(snapshot["state"]["job_id"]==model["job_id"] and snapshot["state"]["phase"]=="active","unexpected membership")
    holder=scope.name+"-benchmark"
    command=make_action(snapshot,"drain",dict(replica=model["id"],job_id=model["job_id"]),
                        actor_id=holder,operation_id=scope.name+"-sse-drain")
    keep(output/"drain-receipt.json",client.apply(command))
    result=client.observe_instance(model["id"])
    check(result["state"]["phase"]=="draining" and result["observations"]["drained"] and
          result["observations"]["unknown_requests"]==result["observations"]["inflight_requests"]==result["observations"]["remaining_programs"]==0,
          "Request Mod did not drain successful Chat and Program traffic")
    keep(output/"drain-readback.json",result)
