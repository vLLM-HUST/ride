"""Generate, replay and reconcile a frozen mixed Program/Chat load across operator events."""
import argparse
import asyncio
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import random
import time
from types import SimpleNamespace
from measure import P, check, digest, legacy, read, records, scoped, snapshot, write


MIXED_CAL=Path(__file__).with_name("mixed-calibration.json")
MC=read(MIXED_CAL)


def trace_rows(rate,length,seed,vary):
    rng=random.Random(seed)
    offset=0.;i=0
    while offset<length:
        kind="chat" if i%2==0 else "program"
        rounds=1 if kind=="chat" else 3
        row=dict(kind=kind,program_id=f"mixed-{seed}-{i}",offset=offset,rounds=rounds,
                 initial=384,growth=64,output=64,seed=rng.getrandbits(64),rewrite_prefix=False,
                 act=[rng.choice(P["reliability"]["act_seconds"]) for _ in range(rounds-1)])
        yield row
        factor=(0.3 if int(offset)//300%2==0 else 0.8) if vary else 1
        offset+=1/(rate*factor);i+=1


def trace_file(path,rate,length,seed,vary):
    with path.open("x") as out:
        for row in trace_rows(rate,length,seed,vary):
            out.write(json.dumps(row)+"\n")


def replayer():
    source=legacy("programs.py")
    loader=importlib.util.spec_from_file_location("ride_mixed_programs",source)
    module=importlib.util.module_from_spec(loader);loader.loader.exec_module(module)
    return module


def mixed_cal_point(root,index):
    folder=root/f"mixed-cal-{index}"
    meta=read(folder/"traffic/run.json")
    trace=records(folder/"trace.jsonl");tasks=records(folder/"traffic/programs.jsonl")
    check(trace==list(trace_rows(MC["rates"][index], MC["arrival_seconds"], MC["seed"]+index, False)), "mixed calibration changed arrival trace")
    check(meta["trace_sha256"]==digest(folder/"trace.jsonl") and meta["model"]==MC["traffic_model"],"wrong mixed calibration manifest")
    check(len(tasks)==len(trace) and {r["program_id"] for r in tasks}=={r["program_id"] for r in trace},"missing calibration arrivals")
    check(meta["deadline"]==MC["deadline_seconds"] and meta["arrival_seconds"]==MC["arrival_seconds"] and meta["drain_seconds"]==MC["drain_seconds"],"calibration windows changed")
    targets=[read(folder/file) for file in ("before.json","after.json")]
    check(all(t["deployment"]=="LLMServer:qwen-7b" and t["target"]==1 and len(t["replicas"])==1 and
              t["replicas"][0]["state"]=="RUNNING" for t in targets),"mixed calibration needs one Ready traffic replica")
    check(all(targets[0][k]==targets[1][k] for k in ("deployment","application","epoch","route","replicas")),
          "calibration replica or application changed")
    requests=records(folder/"traffic/requests.jsonl")
    counts={}
    for row in requests:
        if row["outcome"]=="ok":
            check(row["output_tokens"]>0 and row["input_tokens"]>0 and row["output_text"],"calibration lacks real generation")
            counts[row["program_id"]]=counts.get(row["program_id"],0)+1
    check(all(counts.get(t["program_id"],0)==t["rounds_done"] for t in tasks),"mixed calibration round denominator differs")
    on_time=sum(r["outcome"]=="completed" and r["terminal_at"]-r["arrived_at"]<=MC["deadline_seconds"] for r in tasks)
    paths=["before.json","after.json","trace.jsonl","traffic/programs.jsonl","traffic/requests.jsonl","traffic/run.json"]
    if (root/"mixed-target.json").exists() or (folder/"mixed-target.json").exists():
        check(read(root/"mixed-target.json")==read(folder/"mixed-target.json"),"calibration NPU target changed")
        from mixed_target import check_capacity_effect
        bound=read(root/"mixed-target.json")
        check_capacity_effect("calibration",dict(npu_before=targets[0]["npu"],npu_after=targets[1]["npu"]),bound)
        check(targets[0]["npu"]==targets[1]["npu"] and targets[0]["npu"]["available"]==2,"contaminated mixed calibration allocation")
        paths.append("mixed-target.json")
    return dict(rate=MC["rates"][index],arrivals=len(trace),on_time=on_time,sustainable=on_time/len(trace)>=MC["minimum_deadline_fraction"],
                evidence={p:digest(folder/p) for p in paths})


async def calibrate(root,endpoint,tokenizer):
    check(not (root/"mixed-plan.json").exists(),"mixed protocol already frozen")
    root.mkdir(exist_ok=True,parents=True)
    from ride.sdk import RideClient
    import httpx
    scope=Path(os.environ["RIDE_RUN_DIR"])
    ready=read(scope/"ready.json")
    check(os.environ["RIDE_SHAPE"]=="mixed" and scope.name==ready["run"] and endpoint==ready["endpoint"]
          and os.environ["RIDE_APPLICATION"]==ready["application"],"bind mixed calibration to the actual release")
    from mixed_target import model_sources,prepare,profile,NPU
    from model_deployments import discover
    config=read(scope/"models.json")
    actual_tokenizer=model_sources(config)[MC["traffic_model"]]
    check(tokenizer is None or tokenizer==actual_tokenizer,"wrong calibration tokenizer")
    tokenizer=actual_tokenizer
    hardware=None
    if profile()==NPU:
        import ray
        gcs=read(scope/"head.json")
        ray.init(address=gcs,ignore_reinit_error=True,logging_level="ERROR")
        hardware=prepare(ray,scope,root,ready,config,gcs,create=True)
    runtime=RideClient(ready["management"],token=(scope/"management.token").read_text().strip(),timeout=10)
    dashboard=os.environ["RIDE_DASHBOARD_URL"]
    model_keys=discover(dashboard,os.environ.get("RAY_AUTH_TOKEN"),ready["application"],endpoint,list(model_sources(config)))
    args=SimpleNamespace(dashboard=dashboard,application=ready["application"],model=MC["traffic_model"],deployment=model_keys[MC["traffic_model"]])
    async def target():
        state=await asyncio.to_thread(runtime.status)
        check(not any(r["job_status"] in ("PENDING","RUNNING") for r in state["controllers"]) and
              [r["job_id"] for r in state["model_services"] if r["ready"]]==[ready["job"]],"mixed calibration requires baseline without Mods")
        auth=os.environ.get("RAY_AUTH_TOKEN")
        async with httpx.AsyncClient(headers={"Authorization":"Bearer "+auth} if auth else {},trust_env=False) as http:
            traffic=await snapshot(http,args)
            if hardware is not None:
                from mixed_target import capacity_readback
                cache=await snapshot(http,SimpleNamespace(dashboard=dashboard,application=args.application,model="qwen-0.5b",deployment=model_keys["qwen-0.5b"]))
                ready_groups=[dict(s,ready=sum(r["state"]=="RUNNING" for r in s["replicas"])) for s in (traffic,cache)]
                traffic["npu"]=capacity_readback(ray,hardware,*ready_groups)
            return traffic
    module=replayer()
    for i,rate in enumerate(MC["rates"]):
        folder=root/f"mixed-cal-{i}"
        folder.mkdir(exist_ok=True)
        check({p.name for p in folder.iterdir()} <= {"mixed-target.json"},
              "calibration already sampled; preserve its original denominator")
        if profile()==NPU:
            target_file=folder/"mixed-target.json"
            if target_file.exists():check(read(target_file)==read(root/"mixed-target.json"),"calibration target changed")
            else:write(target_file,read(root/"mixed-target.json"))
        write(folder/"before.json",await target())
        path=folder/"trace.jsonl"
        trace_file(path,rate,MC["arrival_seconds"],MC["seed"]+i,False)
        await module.replay(SimpleNamespace(trace=path,frozen_trace_sha256=digest(path),base_url=endpoint,model=MC["traffic_model"],
                          tokenizer=tokenizer,arrival=MC["arrival_seconds"],drain=MC["drain_seconds"],deadline=MC["deadline_seconds"],
                          out=folder/"traffic",release_programs=False))
        write(folder/"after.json",await target())
        if not mixed_cal_point(root,i)["sustainable"]:break


def generate(root):
    calibration=[];rate=None
    for i in range(len(MC["rates"])):
        point=mixed_cal_point(root,i);calibration.append(point)
        if not point["sustainable"]:break
        rate=point["rate"]
    check(rate is not None and not calibration[-1]["sustainable"],"mixed load calibration not bracketed")
    length=3660
    trace=root/"mixed.jsonl"
    trace_file(trace,rate,length,94319,True)
    plan=dict(calibration=calibration,calibration_contract=digest(MIXED_CAL),trace=digest(trace),binding=digest(root/"operator.json"),
              length=length,drain=60,deadline=45,
              hooks=[[3,"request.hold_and_release"],[330,"capacity.up"],[930,"kv.reset"],
                     [1470,"mod.restart"],[2100,"replica.replace"],[2820,"capacity.down"]])
    write(root/"mixed-plan.json",plan)
    return digest(root/"mixed-plan.json")


def verify_mixed_manifest(root, manifest):
    plan=read(root/"mixed-plan.json")
    check(digest(root/"mixed-plan.json")==manifest and digest(root/"mixed.jsonl")==plan["trace"]
          and digest(root/"operator.json")==plan["binding"] and digest(MIXED_CAL)==plan["calibration_contract"]
          and [mixed_cal_point(root,i) for i in range(len(plan["calibration"]))]==plan["calibration"],"sealed inputs differ")
    rate=plan["calibration"][-2]["rate"]
    check(records(root/"mixed.jsonl")==list(trace_rows(rate,3660,94319,True)), "formal trace differs from registered schedule")
    operator=read(root/"operator.json")
    if "mixed_target" in operator or (root/"mixed-target.json").exists():
        check(operator.get("mixed_target")==read(root/"mixed-target.json") and all(point.get("evidence",{}).get("mixed-target.json")==digest(root/"mixed-target.json") for point in plan["calibration"]),"operator or calibration NPU evidence differs")
    return plan


async def run(root,manifest,output):
    from hooks import Operator
    module=replayer()
    plan=verify_mixed_manifest(root,manifest)
    cfg=read(root/"operator.json")
    output.mkdir(parents=True,exist_ok=False)
    operator=await asyncio.to_thread(Operator,cfg,output)
    workload=asyncio.create_task(module.replay(SimpleNamespace(trace=root/"mixed.jsonl",frozen_trace_sha256=plan["trace"],
        base_url=cfg["request_endpoint"],model=cfg["traffic_model"],tokenizer=cfg["tokenizer"],arrival=plan["length"],
        drain=plan["drain"],deadline=plan["deadline"],out=output/"traffic",release_programs=True)))
    async def inject():
        meta=output/"traffic/run.json"
        while not meta.exists():
            if workload.done():await workload;raise ValueError("traffic stopped before starting")
            await asyncio.sleep(0.25)
        unix=read(meta)["started_unix"]
        failed=[]
        for offset,action in plan["hooks"]:
            await asyncio.sleep(max(0,unix+offset-time.time()))
            check(not workload.done(),"load has terminated")
            try:
                await asyncio.to_thread(operator.apply,action)
            except Exception:
                # Each hook verifies ownership before touching its target and journals the original failure.
                failed.append(action)
        if failed:
            raise RuntimeError("Control actions failed: "+", ".join(failed))
    try:
        outcomes=await asyncio.gather(workload,inject(),return_exceptions=True)
        for result in outcomes:
            if isinstance(result,BaseException):raise result
    finally:
        if not workload.done():workload.cancel()
        await asyncio.gather(workload,return_exceptions=True)


def audit(root, output, manifest):
    plan=verify_mixed_manifest(root,manifest)
    trace=records(root/"mixed.jsonl"); meta=read(output/"traffic/run.json")
    check(meta["trace_sha256"]==digest(root/"mixed.jsonl"),"trace mismatch")
    tasks=records(output/"traffic/programs.jsonl")
    by_id={r["program_id"]:r for r in tasks}
    check(len(tasks)==len(by_id)==len(trace) and set(by_id)=={r["program_id"] for r in trace},"unaccounted arrivals")
    requests=records(output/"traffic/requests.jsonl")
    check(len(requests)==len({r["request_id"] for r in requests}),"duplicate request")
    for item in trace:
        task=by_id[item["program_id"]]
        check(task["arrived_at"]==item["offset"] and task["rounds_expected"]==item["rounds"] and task["kind"]==item["kind"],"task identity drift")
        if task["kind"]=="program" and task["outcome"]=="completed":
            check(task["release"]["released"] and task["release"]["program_id"]==task["program_id"],"unreleased program")
    grouped={pid:[] for pid in by_id}
    for row in requests:
        grouped[row["program_id"]].append(row)
    for pid,turns in grouped.items():
        successful=[r for r in turns if r["outcome"]=="ok"]
        indices=sorted(r["round"] for r in turns)
        check(indices==list(range(len(turns))) and len(turns)<=by_id[pid]["rounds_expected"],"missing, duplicate or unexpected rounds")
        check(len(successful)==by_id[pid]["rounds_done"],"successful round denominator differs")
        if by_id[pid]["outcome"]=="completed":check(len(successful)==by_id[pid]["rounds_expected"],"short completed Program")
    ok=[r for r in requests if r["outcome"]=="ok"]
    check(ok and all(r["output_tokens"]>0 and r["input_tokens"]>0 and r["output_text"] for r in ok),"missing actual generations")
    check(max(r["last_token"] for r in ok)-min(r["arrival"] for r in requests)>=3600,"short workload")
    events=records(output/"effects.jsonl")
    check([e["operation"] for e in events]==[name for _,name in plan["hooks"]],"absent or repeated effect")
    for e in events:
        check("effect" in e and "error" not in e,"control action failed")
        effect=e["effect"]; name=e["operation"]
        if (root/"mixed-target.json").exists():
            from mixed_target import check_capacity_effect
            check_capacity_effect(name,effect,read(root/"mixed-target.json"))
        if name=="request.hold_and_release":
            check(effect["before"]["state"]["phase"]=="inactive" and effect["after"]["state"]["phase"]=="active" and effect["receipt"]["action"]=="activate","no admission transition")
        elif name.startswith("capacity."):
            expected=2 if name=="capacity.up" else 1
            check(effect["before"]["ready"]!=expected and effect["after"]["ready"]==effect["after"]["target"]==expected and effect["receipt"]["result"]["target"]==expected,"capacity readback")
        elif name=="kv.reset":
            warm,cold,rewarm=effect["samples"]
            hits=[s["after"]["hits"]-s["before"]["hits"] for s in (warm,cold,rewarm)]
            check(all(s["after"]["queries"]>s["before"]["queries"] and s["before"]["replica_id"]==s["after"]["replica_id"] for s in (warm,cold,rewarm)), "invalid engine counter sample")
            check(hits[0]>=128 and hits[1]<hits[0]/4 and hits[2]>=128 and effect["receipt"]["result"]["status"]=="ENGINE_RETURNED","missing reset effect")
        elif name=="mod.restart":
            check(effect["exited"]["job_status"]=="FAILED" and effect["restarted"]["ready"] and effect["exited"]["job_id"]!=effect["restarted"]["job_id"] and effect["before"]["state"]==effect["after"]["state"],"mod restart did not restore observed state")
        elif name=="replica.replace":
            before={r["actor_id"] for r in effect["before"]["replicas"] if r["state"]=="RUNNING"}
            after={r["actor_id"] for r in effect["after"]["replicas"] if r["state"]=="RUNNING"}
            check(len(before)==len(after)==2 and before-after=={effect["killed_actor_id"]} and len(after-before)==1,"replica did not recover")
        start=e["start"]-meta["started_unix"];end=e["end"]-meta["started_unix"]
        check(any(r["arrival"] <= end and r["last_token"]>=start for r in ok),"no successful generation overlapped "+e["operation"])
        check(any(r["arrival"]>=end for r in ok),"no post-effect response")
    # Silence at any minute boundary during the hour is visible to the operator.
    for i in range(60):
        check(any(i*60<=r["arrival"]<(i+1)*60 for r in requests),"no arrivals during minute "+str(i))
        check(any(i*60<=r["last_token"]<(i+1)*60 for r in ok),"no successful generations during minute "+str(i))
    failures=[r for r in tasks if r["outcome"]!="completed"]
    return dict(arrivals=len(trace),programs=sum(r["kind"]=="program" for r in tasks),requests=len(requests),
                generated=sum(r["output_tokens"] for r in ok),failures=failures,effects=len(events),
                unexplained_loss_review_required=bool(failures))


def publish_audit(output, result):
    path=output/"dynamic-audit.json"
    if path.exists():check(read(path)==result,"prior mixed audit differs")
    else:write(path,result)
    print(json.dumps(result,indent=2))
    return 3 if result["unexplained_loss_review_required"] else 0


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("action",choices=["calibrate","freeze","run","audit"]);p.add_argument("root",type=Path)
    p.add_argument("--output",type=Path);p.add_argument("--manifest-sha256")
    p.add_argument("--model-endpoint",default=__import__("os").getenv("RIDE_MODEL_URL"));p.add_argument("--tokenizer",help="optional assertion against the deployed model source")
    args=p.parse_args()
    args.root=scoped(args.root)
    if args.output:args.output=scoped(args.output)
    if args.action=="calibrate":asyncio.run(calibrate(args.root,args.model_endpoint,args.tokenizer))
    elif args.action=="freeze":print(generate(args.root))
    elif args.action=="run":asyncio.run(run(args.root,args.manifest_sha256,args.output))
    else:
        result=audit(args.root,args.output,args.manifest_sha256)
        raise SystemExit(publish_audit(args.output,result))
