"""Exercise one actual external scaling writer with concurrent, paired ordinary Chat calls."""
import argparse
import asyncio
import json
import math
import os
from pathlib import Path
import time

import httpx

from hooks import Operator
from measure import check, read, write


def append(path, record):
    with path.open("a") as output:
        output.write(json.dumps(record, ensure_ascii=False) + "\n")


async def chat(client, endpoint, model, arm, i, start, scheduled, evidence):
    row = dict(arm=arm, index=i, scheduled=scheduled, start=time.monotonic()-start,
               unix=time.time(), first_token=None, outcome="error")
    body = dict(model=model, messages=[dict(role="user", content="Explain how water evaporates in two sentences.")],
                temperature=0, max_tokens=32, stream=True, stream_options=dict(include_usage=True))
    try:
        async with client.stream("POST", endpoint+"/v1/chat/completions", json=body,
                                 headers={"X-Request-ID": f"handoff-{arm}-{i}"}) as response:
            row["status"] = response.status_code
            response.raise_for_status()
            async for line in response.aiter_lines():
                if not line.startswith("data:"):
                    continue
                payload = line.removeprefix("data:").strip()
                if payload == "[DONE]":
                    row["done"] = True
                    break
                event = json.loads(payload)
                if event.get("usage"):
                    row["usage"] = event["usage"]
                if any(c.get("delta", {}).get("content") for c in event.get("choices", [])) and row["first_token"] is None:
                    row["first_token"] = time.monotonic() - start
            check(row["first_token"] is not None and row.get("done") and row.get("usage", {}).get("completion_tokens",0)>0,
                  "missing positive generation, tokens or terminal frame")
            row["outcome"] = "ok"
    except asyncio.CancelledError:
        row["outcome"] = "window_expired"
        return row
    except Exception as exc:
        row["error"] = type(exc).__name__ + ": " + str(exc)[:300]
    finally:
        row["end"] = time.monotonic() - start
        append(evidence, row)
    return row


async def engine_snapshot(client, cfg, nodes):
    """Read every Ready worker from its own exporter independently of the Request Mod."""
    from prometheus_client.parser import text_string_to_metric_families
    headers = {"Authorization": "Bearer "+os.environ["RAY_AUTH_TOKEN"]}
    response = await client.get(cfg["dashboard"]+"/api/serve/applications/",headers=headers,timeout=3)
    response.raise_for_status()
    application = response.json()["applications"][cfg["application"]]
    check(application["last_deployed_time_s"]==cfg["epoch"],"application changed during handoff")
    deployment = application["deployments"][cfg["traffic_deployment"]]
    rows = [r for r in deployment["replicas"] if r["state"]=="RUNNING"]
    names = {"ray_ride_vllm_"+key for key in ("num_requests_running","num_requests_waiting","kv_cache_usage_perc","sampled_at_seconds")}

    async def worker(row):
        ip, port = nodes[row["node_id"]]
        check(ip==row["node_ip"],"worker node IP changed")
        result = await client.get(f"http://{ip}:{port}/metrics",timeout=3)
        result.raise_for_status()
        lines = [line for line in result.text.splitlines() if line.split("{",1)[0] in names]
        values = {}
        for family in text_string_to_metric_families("\n".join(lines)):
            for sample in family.samples:
                if sample.labels.get("ReplicaId")==row["replica_id"] and sample.labels.get("WorkerId")==row["worker_id"]:
                    check(sample.name not in values,"duplicate worker metric")
                    values[sample.name]=sample.value
        return {**{k:row[k] for k in ("replica_id","actor_id","worker_id","node_id","node_ip","pid")}, "values":values}
    return {"target":deployment["target_num_replicas"],"workers":await asyncio.gather(*(worker(r) for r in rows))}


class CrossHostPlacement:
    """Reserve only an idle same-host slot during the scoped qualification scale-up."""
    def __init__(self, operator, out):
        self.operator=operator
        self.out=out
        self.group=None

    def acquire(self):
        from ray.util.placement_group import placement_group, placement_group_table
        ray=self.operator.ray
        hosts=self.operator.cfg["mixed_target"]["node_hosts"]
        traffic,cache=self.operator.capacity.observe(),self.operator.kv_capacity.observe()
        check(traffic["target"]==traffic["ready"]==cache["ready"]==cache["target"]==1,"need two actual initial model replicas")
        base,=traffic["replicas"]
        other,=cache["replicas"]
        live={n["NodeID"]:n for n in ray.nodes() if n["Alive"] and n["Resources"].get("NPU")==1}
        check(len(live)==4 and set(live)==set(hosts) and ray.available_resources().get("NPU")==2,"requires two idle NPU slots")
        blocked=[node for node in live if hosts[node]==hosts[base["node_id"]] and node not in (base["node_id"],other["node_id"])]
        check(len(blocked)<=1,"incompatible 2+2 physical placement")
        record=dict(event="before",traffic=base["node_id"],kv=other["node_id"],blocked=blocked,
                    node_hosts=hosts,available_npu=2)
        append(self.out/"placement.jsonl",record)
        if blocked:
            node=blocked[0]
            ip=live[node]["NodeManagerAddress"]
            resource="node:"+ip
            check(live[node]["Resources"].get(resource,0)>=.001,"target node has no advertised address resource")
            self.group=placement_group([{"NPU":1,resource:.001}],strategy="STRICT_PACK",
                                       name=self.operator.cfg["operation_prefix"]+"-same-host")
            ray.get(self.group.ready(),timeout=30)
            state=placement_group_table(self.group)
            assigned=set(state["bundles_to_node_id"].values())
            check(state["state"]=="CREATED" and assigned=={node},"unexpected reservation node")
            append(self.out/"placement.jsonl",dict(event="acquired",id=self.group.id.hex(),node=node,ip=ip,
                                                   available_npu=ray.available_resources().get("NPU",0)))

    def release(self):
        if self.group is None:return
        from ray.util.placement_group import remove_placement_group,placement_group_table
        ray=self.operator.ray
        group=self.group
        remove_placement_group(group)
        from hooks import wait_until
        state=wait_until(lambda:placement_group_table(group).get("state")=="REMOVED",20)
        append(self.out/"placement.jsonl",dict(event="released",id=group.id.hex(),removed=state,
                                              available_npu=ray.available_resources().get("NPU",0)))
        self.group=None


async def exercise(cfg, out):
    operator = Operator(cfg, out)
    nodes={n["NodeID"]:(n["NodeManagerAddress"],n["MetricsExportPort"]) for n in operator.ray.nodes() if n["Alive"]}
    placement=CrossHostPlacement(operator,out)
    try:
        await asyncio.to_thread(placement.acquire)
    except BaseException:
        await asyncio.to_thread(placement.release)
        raise
    start = time.monotonic()
    pending = []
    stop = asyncio.Event()
    async with httpx.AsyncClient(timeout=None, trust_env=False) as client:
        async def traffic():
            i = 0
            while not stop.is_set():
                arm, endpoint = (("native",cfg["model_endpoint"]),("request",cfg["request_endpoint"]))[i%2]
                pending.append(asyncio.create_task(chat(client,endpoint,cfg["traffic_model"],arm,i,start,i,out/"requests.jsonl")))
                i += 1
                try:
                    await asyncio.wait_for(stop.wait(), max(0, start+i-time.monotonic()))
                except asyncio.TimeoutError:
                    pass
        async def telemetry():
            target = cfg["model_resource"]
            while not stop.is_set():
                row = dict(unix=time.time(), offset=time.monotonic()-start)
                try:
                    status, physical = await asyncio.gather(asyncio.to_thread(operator.peer.get,"/status"),engine_snapshot(client,cfg,nodes))
                    row["physical"] = physical
                    row["member"] = status["members"][target]["phase"]
                    row["engine"] = status["engine_metrics"][target]
                    row["routing"] = status["ordinary_request_routing"]
                except Exception as exc:
                    row["error"] = type(exc).__name__ + ": " + str(exc)[:200]
                append(out/"telemetry.jsonl", row)
                try:
                    await asyncio.wait_for(stop.wait(),1)
                except asyncio.TimeoutError:
                    pass
        generator = asyncio.create_task(traffic())
        observer = asyncio.create_task(telemetry())
        try:
            await asyncio.to_thread(operator.release)
            await asyncio.sleep(15)
            windows = {}
            for operation, increase in (("capacity.up",True),("capacity.down",False)):
                at = time.monotonic()-start
                value = await asyncio.to_thread(operator.scale, increase)
                reached = time.monotonic()-start
                append(out/"capacity.jsonl", dict(operation=operation, start=at, end=reached, source=value))
                if increase:
                    node_hosts=cfg["mixed_target"]["node_hosts"]
                    hosts={node_hosts[r["node_id"]] for r in value["after"]["replicas"] if r["state"]=="RUNNING"}
                    check(len(hosts)==2,"both 7B replicas must reach Ready on different physical hosts")
                    await asyncio.to_thread(placement.release)
                windows[operation] = (at, reached+30)
                await asyncio.sleep(30)
        finally:
            stop.set()
            await asyncio.to_thread(placement.release)
            await asyncio.gather(generator, observer)
            if pending:
                _, outstanding = await asyncio.wait(pending,timeout=60)
                for task in outstanding:
                    task.cancel()
            rows = await asyncio.gather(*pending)
    observations=[json.loads(line) for line in (out/"telemetry.jsonl").read_text().splitlines()]
    overlap=[]
    for item in observations:
        if "physical" not in item:continue
        workers=item["physical"]["workers"]
        if len(workers)!=2:continue
        def fresh(worker):
            values=worker["values"]
            stamp=values.get("ray_ride_vllm_sampled_at_seconds")
            return len(values)==4 and stamp is not None and -2<=item["unix"]-stamp<=30
        if sum(fresh(worker) for worker in workers)==1:
            overlap.append(item["offset"])
    for operation, (at, end) in windows.items():
        for arm in ("native","request"):
            group = [r for r in rows if r["arm"]==arm and at<=r["start"]<=end]
            check(group and all(r["outcome"]=="ok" for r in group), f"{operation} {arm} has missing or failed calls")
            latency = sorted((r["first_token"]-r["scheduled"])*1000 for r in group)
            append(out/"latencies.jsonl",dict(operation=operation,arm=arm,denominator=len(group),
                                            ttft_median_ms=latency[math.ceil(len(group)*.5)-1],
                                            ttft_p95_ms=latency[math.ceil(len(group)*.95)-1]))
    covered={arm:[r["index"] for r in rows if r["arm"]==arm and any(abs(r["start"]-at)<=1.1 for at in overlap)]
             for arm in ("native","request")}
    write(out/"coverage.json",dict(one_fresh_worker_offsets=overlap,chat_indices=covered))
    check(all(covered.values()),"incomplete telemetry transition did not overlap real Chat on both endpoints")
    check(all(r["outcome"]=="ok" for r in rows),"failed Chat outside capacity action")
    return rows


def isolated_scope(source,out,label):
    out.mkdir(mode=0o700)
    # Use fresh controller IDs, action keys, SQLite, output and writer credentials.
    # The managed application and both actual model Jobs remain untouched.
    scope=out/(source.name+"-"+label)
    scope.mkdir(mode=0o700)
    ready=read(source/"ready.json")
    check(ready["run"]==source.name,"different source run")
    ready["run"]=scope.name
    write(scope/"ready.json",ready)
    for name in ("head.json","models.json","npu-pods.json","mixed-model-lock.json","management.token","kv-writer.token"):
        src=source/name
        check(src.is_file() and not src.is_symlink(),"missing original scoped input")
        if name.endswith(".token"):
            check(src.stat().st_uid==os.getuid() and src.stat().st_mode & 0o077==0,"capability owner or mode changed")
            os.link(src,scope/name)
        else:
            with os.fdopen(os.open(scope/name,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600),"wb") as dest:
                dest.write(src.read_bytes())
    os.environ["RIDE_RUN_DIR"]=str(scope)
    import ray
    from mixed_target import prepare
    gcs=read(scope/"head.json")
    ray.init(address=gcs,ignore_reinit_error=True,logging_level="ERROR")
    prepare(ray,scope,out,ready,read(scope/"models.json"),gcs,create=True)
    return scope


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--study",type=Path,required=True)
    args=parser.parse_args()
    source=args.source
    out=args.study/"handoff"
    from fixture import setup,remove
    scope=isolated_scope(source,out,"handoff")
    try:
        setup(scope,out,scope.name,18701)
        asyncio.run(exercise(read(out/"operator.json"),out))
    finally:
        if (out/"fixture/scope.json").is_file():
            remove(out)
        for name in ("management.token","kv-writer.token"):
            (scope/name).unlink(missing_ok=True)


if __name__=="__main__":
    main()
