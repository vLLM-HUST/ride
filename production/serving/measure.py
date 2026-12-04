"""Real, single-ingress open-loop chat; calibration, freeze and paired formal replay."""
import argparse
import asyncio
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys
import time
from urllib.parse import urlsplit

HERE = Path(__file__).resolve().parent
PROTOCOL = HERE / "protocol.json"
P = json.loads(PROTOCOL.read_text())
F = P["formal"]
C = P["calibration"]


def scoped(path):
    root=os.environ.get("RIDE_RUN_DIR")
    if not root:return path.resolve()
    bound=Path(root).resolve()
    target=path.resolve()
    allowed=[bound]
    if campaign:=os.environ.get("RIDE_CAMPAIGN_DIR"):
        cp=Path(campaign)
        check(cp.is_dir() and not cp.is_symlink() and cp.stat().st_uid==os.getuid() and cp.stat().st_mode & 0o077 == 0,
              "campaign must be a private directory of this operator")
        allowed.append(cp.resolve())
    check(any(target==base or base in target.parents for base in allowed),"path outside assigned release generation/campaign")
    return target


def legacy(name):
    embedded=HERE/"legacy"/name
    return embedded if embedded.is_file() else HERE.parents[1]/"benchmarks"/"v01"/name


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write(path, value):
    with path.open("x") as out:
        json.dump(value, out, indent=2)
        out.write("\n")


def read(path):
    return json.loads(path.read_text())


def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def p95(values):
    return sorted(values)[math.ceil(0.95 * len(values)) - 1] if values else None


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def rows_for(rate, window, seed, key):
    for i in range(math.ceil(rate * window)):
        yield {"request": f"prod-{key}-{seed}-{i}", "index": i, "offset": i / rate}


def summary(folder):
    meta = read(folder / "run.json")
    check(meta["protocol"] == digest(PROTOCOL), "protocol mismatch")
    trace = list(rows_for(meta["rate"], meta["arrival_seconds"], meta["seed"], meta["key"]))
    rows = records(folder / "requests.jsonl")
    by_id = {r["request"]: r for r in rows}
    check(len(rows) == len(by_id) == len(trace), "missing or duplicate arrivals")
    for plan in trace:
        row = by_id[plan["request"]]
        check(all(row[k] == v for k,v in plan.items()), "arrival differs from schedule")
        check(row["end"] >= row["offset"] and row["outcome"] in {"ok","error","window_expired"}, "invalid outcome")
    ok = [r for r in rows if r["outcome"] == "ok"]
    for r in ok:
        check(r["prompt_tokens"] == F["prompt_tokens"] and r["output_tokens"] == F["output_tokens"], "incorrect real token counts")
        check(r["offset"] <= r["dispatch"] <= r["first"] <= r["last"] <= r["end"], "inconsistent timestamps")
        check(len(r["output_sha256"]) == 64, "missing generated content hash")
    latencies = [r["end"] - r["offset"] for r in ok]
    on_time = sum(t <= F["request_deadline_s"] for t in latencies)
    total_window = meta["arrival_seconds"] + meta["drain_seconds"]
    return dict(arrivals=len(trace), completed=len(ok), failures=len(trace)-len(ok), on_time=on_time,
                sustainable=on_time/len(trace) >= F["minimum_on_time_fraction"] and bool(ok) and p95(latencies) <= C["max_p95_s"],
                goodput=on_time/total_window, end_p95=p95(latencies), ttft_p95=p95([r["first"]-r["offset"] for r in ok]),
                tpot_p95=p95([(r["last"]-r["first"])/(r["output_tokens"]-1) for r in ok]),
                tokens=sum(r["output_tokens"] for r in ok), offered_rate=meta["rate"])


async def snapshot(client, args):
    response = await client.get(args.dashboard.rstrip("/")+"/api/serve/applications/", timeout=8)
    response.raise_for_status()
    app = response.json()["applications"][args.application]
    from model_deployments import resolve
    name=resolve(app["deployments"],[args.model])[args.model]
    check(args.deployment is None or args.deployment==name,"requested deployment differs from live model binding")
    dep = app["deployments"][name]
    replicas = [{k:r[k] for k in ("replica_id","state","node_id","actor_id","pid","node_ip")} for r in dep["replicas"]]
    return dict(time=time.time(),application=args.application,deployment=name,epoch=app["last_deployed_time_s"],
                route=app["route_prefix"],status=dep["status"],target=dep["target_num_replicas"],replicas=replicas)


async def measure(args, plan, folder):
    import httpx
    from transformers import AutoTokenizer
    sys.path.insert(0, str(legacy("chat.py").parent))
    from chat import prompts

    window, drain = plan["arrival_seconds"], plan["drain_seconds"]
    bound=binding(folder.parent)
    check(args.model==bound["model"],"model differs from release binding")
    trace = list(rows_for(plan["rate"], window, plan["seed"], plan["key"]))
    # Require this specific live generation to attest the campaign before use.
    if scope_name:=os.getenv("RIDE_RUN_DIR"):
        from binding import object_hash
        scope=Path(scope_name)
        ident=read(folder.parent/(scope.name+"-identity.json"))
        check(ident["binding"]==object_hash(bound) and ident["application"]==args.application and
              ident["shape"]==("native" if plan["arm"]=="ray-default" else "capacity"),"arm identity or generation mismatch")
        check(os.getenv("RIDE_APPLICATION")==args.application,"HTTP application differs from live release")
        check(args.tokenizer==read(scope/"models.json")["args"]["llm_configs"][0]["model_loading_config"]["model_source"],
              "tokenizer path differs from attested artifact")
    tokenizer = AutoTokenizer.from_pretrained(args.tokenizer, local_files_only=True)
    # Tokenize before the scheduled arrival clock starts. Reuse the existing exact-512-token constructor.
    inputs = prompts(tokenizer, plan["seed"], len(trace))
    folder.mkdir(parents=True, exist_ok=False)
    auth = os.environ.get("RAY_AUTH_TOKEN")
    headers = {"Authorization":"Bearer "+auth} if auth else {}
    limits = httpx.Limits(max_connections=None,max_keepalive_connections=32)
    async with httpx.AsyncClient(timeout=None,trust_env=False,limits=limits) as http, httpx.AsyncClient(headers=headers,trust_env=False) as control:
        role=plan["arm"]
        if role!="ray-default":
            check(args.runtime is not None,"non-native arm requires actual RIDE Runtime identity")
            management_headers={}
            if args.management_token_file:
                management_headers["Authorization"]="Bearer "+args.management_token_file.read_text().strip()
            # Dashboard and RIDE credentials are distinct. Never send the Ray token to RIDE.
            async with httpx.AsyncClient(headers=management_headers,trust_env=False) as management:
                status=await management.get(args.runtime.rstrip("/")+"/api/v1/status",timeout=8)
            status.raise_for_status()
            state=status.json()
            check(state["workspace"]==bound["workspace"],"unexpected workspace")
            models=[r for r in state["model_services"] if r.get("ready") and r.get("endpoint")]
            check(len(models)==1,"performance arm requires one owned model application")
            mods=[r for r in state["controllers"] if r.get("job_status")=="RUNNING"]
            expected=[] if role=="ride-off" else [bound["noop_type"] if role=="ride-noop" else bound["request_type"]]
            check(sorted(r.get("type") for r in mods)==expected and all(r.get("ready") for r in mods),"unexpected active Mods")
            expected_endpoint=mods[0]["endpoint"] if role=="ride-request" else models[0]["endpoint"]
            check(args.endpoint.rstrip("/")==expected_endpoint.rstrip("/"),"arm endpoint differs from Runtime")
            write(folder/"runtime.json",{"workspace":state["workspace"],"run_id":state["run_id"],"mods":[{k:r.get(k) for k in ("type","id","job_id","endpoint","ready")} for r in mods],"model_jobs":[r["job_id"] for r in models]})
        observed = await snapshot(control,args)
        args.deployment=observed["deployment"]
        write(folder/"before.json",observed)
        check(observed["target"] == plan["replicas"] and sum(r["state"]=="RUNNING" for r in observed["replicas"]) == plan["replicas"], "unexpected Ready capacity")
        observed_path=urlsplit(args.endpoint).path.rstrip("/")
        if plan["arm"]!="ride-request":
            check(observed_path==observed["route"].rstrip("/"), "single ingress does not match discovered route")
        # Bind all arms to the named served model, including the request Mod endpoint.
        catalog_endpoint=models[0]["endpoint"] if role=="ride-request" else args.endpoint
        catalog=await http.get(catalog_endpoint.rstrip("/")+"/v1/models",timeout=10)
        catalog.raise_for_status()
        check(args.model in {m["id"] for m in catalog.json()["data"]},"wrong model catalog")
        meta = dict(plan,binding=digest(folder.parent/"binding.json"),endpoint=args.endpoint,model=args.model,application=args.application,deployment=args.deployment,unix=time.time())
        npu=bound.get("hardware_profile")=="9460-ascend"
        if npu:
            from ascend import placement
            check(bool(os.getenv("RIDE_RUN_DIR")),"NPU qualification requires a live campaign generation")
            meta["physical_hosts"]=placement(scope,args.application,bound["npu_devices"])
            meta["hardware_profile"]="9460-ascend"
            write(folder/"npu-attestation.json",read(scope/"npu-attestation.json"))
            meta["npu_attestation_sha256"]=digest(folder/"npu-attestation.json")
        write(folder/"run.json",meta)
        import ray
        if not ray.is_initialized():
            ray.init(address=args.ray_address,logging_level="ERROR")
        check(ray.__version__=="2.60.0","unsupported Ray version")
        def gpu_sample():
            if npu:
                members={r["NodeID"] for r in ray.nodes() if r["Alive"] and r["Resources"].get("NPU")==1}
                check(members==set(meta["physical_hosts"]) and ray.get_runtime_context().gcs_address==read(scope/"head.json"),"different NPU cluster")
                return {"unix":time.time(),"total":ray.cluster_resources().get("NPU",0),
                        "available":ray.available_resources().get("NPU",0), "nodes":sorted(members),"accelerator":"NPU"}
            return {"unix":time.time(),"total":ray.cluster_resources().get("GPU",0),
                    "available":ray.available_resources().get("GPU",0),
                    "nodes":[n["NodeID"] for n in ray.nodes() if n["Alive"]]}
        def record_gpu(file):
            sample=gpu_sample()
            check(sample["total"]==4 and all(r["node_id"] in sample["nodes"] for r in observed["replicas"]),
                  "GPU observation from different cluster")
            file.write(json.dumps(sample)+"\n");file.flush()
        stopped=asyncio.Event()
        async def sampling():
            with (folder/"resources.jsonl").open("x") as file:
                while True:
                    await asyncio.to_thread(record_gpu,file)
                    if stopped.is_set():break
                    try:await asyncio.wait_for(stopped.wait(),timeout=2)
                    except asyncio.TimeoutError:pass
        sampler=asyncio.create_task(sampling())
        start = time.monotonic()
        with (folder/"requests.jsonl").open("x") as out:
            async def one(item):
                row=dict(item,outcome="error")
                try:
                    await asyncio.sleep(max(0,start+item["offset"]-time.monotonic()))
                    row["dispatch"]=time.monotonic()-start
                    body=dict(model=args.model,messages=inputs[item["index"]],max_tokens=F["output_tokens"],ignore_eos=True,
                              temperature=0,stream=True,stream_options={"include_usage":True})
                    content=[]; done=False
                    async with http.stream("POST",args.endpoint.rstrip("/")+"/v1/chat/completions",json=body,headers={"X-Request-ID":item["request"]}) as response:
                        response.raise_for_status()
                        async for line in response.aiter_lines():
                            if not line.startswith("data:"):continue
                            data=line[5:].strip()
                            if data=="[DONE]":done=True;break
                            event=json.loads(data)
                            check(event["model"]==args.model,"model mismatch on stream")
                            for choice in event.get("choices",[]):
                                part=(choice.get("delta") or {}).get("content")
                                if part:
                                    content.append(part)
                                    row["last"]=time.monotonic()-start
                                    row.setdefault("first",row["last"])
                            if event.get("usage"):
                                row["prompt_tokens"]=event["usage"]["prompt_tokens"]
                                row["output_tokens"]=event["usage"]["completion_tokens"]
                    check(done and content,"incomplete stream")
                    check(row.get("output_tokens")==F["output_tokens"] and row.get("prompt_tokens")==F["prompt_tokens"],"wrong token budget")
                    row.update(outcome="ok",output_sha256=hashlib.sha256("".join(content).encode()).hexdigest())
                except asyncio.CancelledError:
                    row["outcome"]="window_expired"
                    raise
                except Exception as error:
                    row["error"]=f"{type(error).__name__}: {str(error)[:160]}"
                finally:
                    row["end"]=time.monotonic()-start
                    out.write(json.dumps(row)+"\n");out.flush()
            tasks=[asyncio.create_task(one(item)) for item in trace]
            _,pending=await asyncio.wait(tasks,timeout=max(0,start+window+drain-time.monotonic()))
            for task in pending:task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
        # Observe allocated devices through the whole frozen drain window, including idle time.
        await asyncio.sleep(max(0,start+window+drain-time.monotonic()))
        stopped.set()
        await sampler
        after=await snapshot(control,args)
        write(folder/"after.json",after)
        check(observed["epoch"]==after["epoch"] and sorted(r["replica_id"] for r in observed["replicas"])==sorted(r["replica_id"] for r in after["replicas"]),"replica membership changed during fixed-capacity comparison")
    return summary(folder)


def plan(key,rate,seed,arm,replicas,phase):
    return dict(key=key,phase=phase,rate=rate,seed=seed,arm=arm,replicas=replicas,protocol=digest(PROTOCOL),
                arrival_seconds=F["arrival_seconds"],drain_seconds=F["drain_seconds"])


def binding(root):
    path=root/"binding.json"
    value=read(path)
    for k in ("candidate_sha256","model_revision_sha256","configuration_sha256","tokenizer_sha256"):
        check(re.fullmatch(r"[0-9a-f]{64}",value[k]) is not None,"missing frozen artifact digest "+k)
    if value.get("hardware_profile")=="9460-ascend":
        from ascend import validated_hardware
        validated_hardware(value["npu_devices"])
        check("gpu_uuids" not in value,"ambiguous hardware identity")
    else:
        check("hardware_profile" not in value,"unexpected hardware profile")
        check(len(set(value["gpu_uuids"]))==4 and all(u.startswith("GPU-") for u in value["gpu_uuids"]),
              "expected four distinct real device UUIDs")
    check(all(isinstance(value[k],str) and value[k] for k in ("model","noop_type","request_type","workspace")),"missing identity")
    return value


def calibration_plan(index):
    return plan(f"cal-{index}",C["rate_grid"][index],C["seed"],"ray-default",1,"calibration")


def freeze(root):
    bound=binding(root)
    measurements=[]; prior_rate=None
    for idx,rate in enumerate(C["rate_grid"]):
        item=calibration_plan(idx); path=root/item["key"]
        meta=read(path/"run.json")
        check(meta["binding"]==digest(root/"binding.json") and all(meta.get(k)==v for k,v in item.items()),"wrong calibration registry or ordering")
        before,after=[read(path/name) for name in ("before.json","after.json")]
        check(before["target"]==after["target"]==1 and before["epoch"]==after["epoch"] and
              len(before["replicas"])==len(after["replicas"])==1 and before["replicas"][0]["state"]==after["replicas"][0]["state"]=="RUNNING" and
              before["replicas"][0]["replica_id"]==after["replicas"][0]["replica_id"],"invalid calibration replica state")
        artifact_names=["run.json","requests.jsonl","before.json","after.json"]
        if bound.get("hardware_profile")=="9460-ascend":
            from ascend import verified_batch_hosts
            hosts=verified_batch_hosts(path,meta,bound)
            resource=records(path/"resources.jsonl")
            check(bool(resource) and all(r.get("accelerator")=="NPU" and set(r["nodes"])==set(hosts)
                  and r["total"]==4 and r["available"]==3 for r in resource),"invalid NPU calibration allocation")
            artifact_names.extend(["npu-attestation.json","resources.jsonl"])
        observed=summary(path)
        measurements.append(dict(key=item["key"],rate=rate,results=observed,
                                 digests={f:digest(path/f) for f in artifact_names}))
        if not observed["sustainable"]:break
        prior_rate=rate
    check(prior_rate is not None and not measurements[-1]["results"]["sustainable"],"calibration did not bracket capacity")
    jobs=[]
    for repeat, seed in enumerate(F["seeds"]):
        arms=F["arms"][repeat:]+F["arms"][:repeat]
        for n in F["replicas"]:
            for idx,multiplier in enumerate(F["rate_grid_multipliers"]):
                for arm in arms:
                    key=f"r{repeat}-n{n}-m{idx}-{arm}"
                    jobs.append(plan(key,prior_rate*multiplier,seed,arm,n,"formal"))
    return dict(protocol=digest(PROTOCOL),binding=digest(root/"binding.json"),calibration=measurements,base_rate=prior_rate,jobs=jobs)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("command",choices=["calibrate","freeze","run","summary"])
    parser.add_argument("root",type=Path)
    parser.add_argument("--endpoint",default=os.getenv("RIDE_MODEL_URL"));parser.add_argument("--dashboard",default=os.getenv("RIDE_DASHBOARD_URL"))
    parser.add_argument("--runtime",default=os.getenv("RIDE_MANAGEMENT_URL"));parser.add_argument("--management-token-file",type=Path,default=os.getenv("RIDE_MANAGEMENT_TOKEN_FILE"));parser.add_argument("--ray-address",default="auto");parser.add_argument("--application",default=os.getenv("RIDE_APPLICATION"));parser.add_argument("--deployment");parser.add_argument("--model")
    parser.add_argument("--tokenizer");parser.add_argument("--key");parser.add_argument("--manifest-sha256")
    a=parser.parse_args()
    a.root=scoped(a.root)
    path=a.root/"frozen.json"
    if a.command=="summary":print(json.dumps(summary(a.root),indent=2));return
    if a.command=="freeze":
        frozen=freeze(a.root)
        write(path,frozen)
        print(digest(path));return
    check(all((a.endpoint,a.dashboard,a.application,a.model,a.tokenizer)),"bind data and management endpoints, deployment, model and tokenizer")
    if a.command=="calibrate":
        check(not path.exists(),"calibration already frozen")
        for i in range(len(C["rate_grid"])):
            item=calibration_plan(i)
            folder=a.root/item["key"]
            if folder.exists() and os.environ.get("RIDE_RESUME_CALIBRATION")=="1":
                # A completed retry must validate actual trace, model, epoch and resource samples.
                meta=read(folder/"run.json")
                check(all(meta.get(k)==v for k,v in item.items()) and meta["binding"]==digest(a.root/"binding.json")
                      and meta["application"]==a.application,"wrong prior calibration release")
                before,after=(read(folder/n) for n in ("before.json","after.json"))
                check(before["epoch"]==after["epoch"] and before["target"]==after["target"]==1 and
                      len(before["replicas"])==len(after["replicas"])==1 and
                      before["replicas"][0]["state"]==after["replicas"][0]["state"]=="RUNNING" and
                      before["replicas"][0]["replica_id"]==after["replicas"][0]["replica_id"],"incomplete calibration window")
                if binding(a.root).get("hardware_profile")=="9460-ascend":
                    from ascend import verified_batch_hosts
                    hosts=verified_batch_hosts(folder,meta,binding(a.root))
                    samples=records(folder/"resources.jsonl")
                    check(samples and all(s.get("accelerator")=="NPU" and set(s["nodes"])==set(hosts) and
                          s["total"]==4 and s["available"]==3 for s in samples),"incomplete calibration devices")
                result=summary(folder)
            else:
                result=asyncio.run(measure(a,item,folder))
            if not result["sustainable"]:break
        return
    check(digest(path)==a.manifest_sha256,"frozen manifest digest mismatch")
    frozen=read(path)
    check(freeze(a.root)==frozen,"calibration bytes or frozen schedule changed")
    item,=[p for p in frozen["jobs"] if p["key"]==a.key]
    print(json.dumps(asyncio.run(measure(a,item,a.root/item["key"])),indent=2))


if __name__=="__main__":
    main()
