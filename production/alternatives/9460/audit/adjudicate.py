"""Recompute P1, P3 and P7 subclauses from one locked 9460 qualification's raw outputs."""
import argparse
import hashlib
import json
import sqlite3
from pathlib import Path


def load(path):
    return json.loads(path.read_bytes())


def lines(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def review(folder, audit_dir):
    production = audit_dir.parents[2]
    contract = load(production/"ACCEPTANCE.yaml")
    files = {}
    def get(relative, *, stream=False):
        p = folder/relative
        files[relative] = hashlib.sha256(p.read_bytes()).hexdigest()
        return lines(p) if stream else load(p)
    installed = load(audit_dir/"mixed-jobs.json")
    target = get("completed-workload/mixed-target.json")
    live = get("operate_dual-status.json")
    frozen = get("operate_mixed-freeze.json")["result"]
    run = get("completed-workload/mixed-run/traffic/run.json")
    require((installed["application"], installed["model_job"], installed["manifest_sha256"]) ==
            (target["application"],target["model_job"],frozen["seal"]) and live["job"] == target["model_job"],
            "qualification identity differs")
    snapshots = [r["snapshot"] for r in get("p7-mixed-inspector.jsonl",stream=True)]
    require(all(x["application"] == target["application"] and x["run_id"] == installed["runtime"] for x in snapshots),
            "inspector scope differs")
    effects = {r["operation"]:r["effect"] for r in get("completed-workload/mixed-run/effects.jsonl",stream=True)}
    cancel = get("after-teardown/cancel-probe/events.jsonl",stream=True)
    bind, = [e for e in cancel if e["event"]=="binding"]
    require((bind["application"], bind["model_job"], bind["run"]) ==
            (target["application"],target["model_job"],target["scope"]), "cancel target differs")
    p8=get("p8.json")
    require((p8["model_job"],p8["runtime"]) == (live["job"],installed["runtime"]), "SDK owner differs")
    ack, = [r for r in p8["events"] if r["event"]=="acknowledge"]
    jobs={r["type"]:r["job_id"] for r in snapshots[0]["jobs"] if r["kind"]=="controllers" and r["ready"]}
    out={}
    def entry(number, label, observed, missing=(), *, negative=False):
        group,index=number.split(".")
        out[number]=dict(contract=contract["checks"][group]["assertions"][int(index)-1],
                         status="FAIL" if negative else "NOT RUN" if missing else "PASS",
                         label=label,observed=observed,missing=list(missing))

    require(len(jobs)==3 and {r["kind"]:r["job"] for r in installed["submissions"]}==jobs and
            all(r["entry_group"]=="ride.controllers" for r in installed["submissions"]), "plugin discovery or Job join failed")
    entry("P1.1","plugin discovery and Ray submissions",installed["submissions"])
    require(ack["unauthorized_status"]==403 and ack["before"]["resource_version"]==ack["denied_readback"]["resource_version"] and
            ack["receipt"]["owner_uid"]==ack["before"]["owner_uid"],"SDK authentication/readback mismatch")
    # Independent CPU Ray cluster, genuine filesystem side effects and exactly the same Core wheel bytes.
    cpu=production/"review/p1/evidence-02"
    core=load(cpu/"installed-core.json")
    physical=load(audit_dir.parent/"release/evidence/metrics6-physical-preflight.json")
    corewheel="ride_control_plane-0.3.5rc2-py3-none-any.whl"
    require(core["sha256"]==physical["candidate"][corewheel]["sha256"],"CPU fault probe used a different RIDE Core")
    rawcpu={r["stage"]:r for r in lines(cpu/"events.jsonl")}
    denied={stage:rawcpu[stage] for stage in ("unauthorized-action","stale-version","foreign-owner","conflicting-operation")}
    require(all(r["before"]==r["after"] and r["http"]==(403 if k=="unauthorized-action" else 409)
                for k,r in denied.items()),"a rejected operation changed the external object or journal")
    entry("P1.2","scoped action identity, version and conflicts",dict(cpu_namespace=rawcpu["environment"]["namespace"],
          cpu_ray=rawcpu["environment"]["ray"],cpu_core_wheel=core["sha256"],cpu_asset="private file inode and SQLite",
          rejection_statuses={k:r["http"] for k,r in denied.items()},real_sdk_unauthorized=403,
          before=ack["before"]["resource_version"],after_denied=ack["denied_readback"]["resource_version"],
          owners={k:e["receipt"]["owner_id"] for k,e in effects.items() if "receipt" in e}))
    reset=effects["kv.reset"]["receipt"];restart=effects["mod.restart"]
    require(reset==restart["replayed"] and restart["before"]["resource_version"]==restart["after"]["resource_version"] and
            restart["exited"]["job_status"]=="FAILED","KV restart did not replay the same effect")
    fault=rawcpu["uncertain-replay-after-fault"]
    release=rawcpu["release"]; replacement=rawcpu["completed-replay-after-replacement"]
    physical_effects=lines(cpu/"effects.jsonl")
    with sqlite3.connect((cpu/"journal.sqlite").resolve().as_uri()+"?mode=ro&immutable=1",uri=True) as db:
        ledger={op:(state,returned) for op,state,returned in db.execute("SELECT id,status,result IS NOT NULL FROM operations")}
    require(ledger=={"first":("COMPLETED",1),"uncertain":("UNKNOWN",0)} and
            [e["value"] for e in physical_effects]==["one","interrupt-before-receipt"] and len({e["inode"] for e in physical_effects})==1 and
            fault["http"]==409 and fault["before"]==fault["after"] and release["job0"]=="FAILED" and
            release["job1"]=="STOPPED" and replacement["job0"]!=replacement["job1"],"unexpected replay or unverified writer replacement")
    entry("P1.3","committed replay on model KV and crash before completion on the same Core",
          dict(kv_operation=reset["operation_id"],before=restart["before"]["resource_version"],after=restart["after"]["resource_version"],
               cpu_owner=rawcpu["environment"]["namespace"],cpu_original_job=replacement["job0"],cpu_replacement_job=replacement["job1"],
               cpu_persisted=ledger,cpu_known_and_interrupted_effects=len(physical_effects),cpu_replay_http=fault["http"],
               scope="Real Qwen KV replay after commit; distinct CPU Ray deployment proved uncertain replay using real filesystem writes."))
    rejects=[r for r in p8["events"] if r["event"]=="reject"]
    require(len(rejects)==2 and all(r["status"]==409 and r["after"]=="RUNNING" for r in rejects),"incorrect Job stop was not refused")
    entry("P1.4","stop precondition and controller failure isolation",dict(rejected_job_ids=[r["job"] for r in rejects],kv_failed=restart["exited"]["job_id"],model_job=live["job"]),
          ["A deliberately conflicting native autoscaling configuration requires a rejected action and unchanged Serve configuration."])
    catalog=set(live["models"])
    require(catalog=={"qwen-0.5b","qwen-7b"} and all({r["stream"] for r in m["responses"]}=={True,False} and
            all(r["text"] and r["usage"]["completion_tokens"]>0 for r in m["responses"]) for m in live["models"].values()),"model generation mismatch")
    unknown,=[r for r in cancel if r["event"]=="unknown_model"]
    require(unknown["status"]==404 and unknown["model"] not in catalog and unknown["model"] in unknown["error"],"missing unknown model rejection")
    entry("P3.1","dual-model HTTP",dict(endpoint=live["endpoint"],positive_responses={m:len(v["responses"]) for m,v in live["models"].items()},unknown=unknown))
    widths=sorted({d["ready"] for x in snapshots for dep,d in x["deployments"].items() if dep=="LLMServer:qwen-7b"})
    entry("P3.2","single ingress, request IDs and calibrated widths",dict(mixed_ready_widths=widths),
          ["Join 1, 2 and 4 Ready replicas with routed request IDs and saturation at each width using the dedicated P4/P6 studies."])
    close,=[r for r in cancel if r["event"]=="client_closed"]
    saved,=[r for r in cancel if r["event"]=="engine_log_readback" and r["request_id"]==close["request_id"]]
    aborts=[m["raw_sha256"] for node in saved["rows"] for m in node["matches"] if m["engine_request_id"].startswith(close["response_id"])
            and "Aborted request" in m["message"] and m["engine_request_id"] in m["message"]]
    t=installed["constructed_transport"]; identity=get("completed-workload/fixture/precheck-generations.json")["identity"]
    require(aborts and t["source_sha256"]==identity["ride_managed_original.py"] and run["business_timeout"]==-1 and
            t["queue_resume_seconds"]==-1 and set(t["model_http_timeouts"].values())=={None}, "queue/transport or abort evidence missing")
    after=[r for r in cancel if r["unix"]>close["unix"] and r["event"] in ("done","response") and
           (r.get("usage") or r["body"]["usage"])["completion_tokens"]>0]
    require(len(after)==4,"expected four real completions after cancellation")
    entry("P3.3","real cancel, recovery, effective waits",dict(engine_abort_hashes=aborts,post_cancel_generations=len(after),
          client_seconds=run["business_timeout"],resume_seconds=t["queue_resume_seconds"],outbound_http=t["model_http_timeouts"],
          verification="Recorded live client, real queue cancellation and source identity; isolated construction of the same installed Request transport."))
    entry("P3.4","sustained goodput by capacity",{},["P6 needs saturated replicated 1/2/4-window goodput comparisons."])
    actions={r["operation_id"] for x in snapshots for r in x["request_actions"] if "operation_id" in r}
    require(actions,"no observed action identity")
    preflight=load(audit_dir/"active-program-preflight.json")
    outcomes=load(audit_dir/"active-program-outcomes.json")
    observed=preflight["sample"]
    names={p["program_id"] for p in observed["program_objects"] if p["state"]=="active" and p["status"]=="reasoning"}
    returned={r["fields"]["request_id"] for n,r in outcomes.items() if n.startswith("stream-") and r["fields"]["usage"]["completion_tokens"]>0}
    ready_jobs={j["job_id"] for j in observed["jobs"] if j["ready"] and j["job_status"]=="RUNNING"}
    nodes={r["node_id"] for r in observed["resources"] if r["capacity"].get("NPU")==1}
    replica,=observed["deployments"]["LLMServer:qwen-0_5b"]["replicas"]
    require(names and all(pid+"-program" in returned for pid in names) and
            {preflight["model_job"],preflight["controller_job"]}==ready_jobs and replica["node_id"] in nodes and
            replica["actor_id"] and observed["request_actions"][0]["operation_id"]=="request-preflight-activate" and
            outcomes["drain-readback.json"]["fields"]["drained"] and not any(outcomes["settled.json"]["fields"].values()),
            "no complete one-scope snapshot joined to independently completed client Programs")
    entry("P7.1","real identities and last action obtained together with read-only inspector",dict(
          integrated_snapshots=len(snapshots),integrated_application=live["application"],controllers=sorted(jobs),actions=sorted(actions),
          preflight_application=observed["application"],preflight_model_job=preflight["model_job"],ready_jobs=sorted(ready_jobs),
          active_program_ids=sorted(names),node_id=replica["node_id"],replica_id=replica["replica_id"],actor_id=replica["actor_id"],
          scope="Independent P6 preflight of the same Request wheel on one real deployment; integrated dual-model snapshots are a different Job."))
    def alertset(row):
        return {(r["alert"],r["resource"]) for r in row["alerts"]}
    recovered=[]
    for i,snapshot in enumerate(snapshots[:-1]):
        for alarm,resource in sorted(alertset(snapshot)-alertset(snapshots[i+1])):
            recovered.append(dict(alert=alarm,resource=resource,raised=snapshot["sampled_at"],clear=snapshots[i+1]["sampled_at"]))
    require(any(r["alert"]=="deployment_capacity_unhealthy" for r in recovered),"capacity alarm recovery missing")
    entry("P7.2","scoped alerts and clearance",dict(cleared=recovered),
          ["No failed or stale Controller was sampled and subsequently cleared within this candidate's 8 inspector snapshots.",
           "No transition from unavailable to recovered telemetry was sampled within this candidate."])
    victim=load(audit_dir.parent/"study/mixed-evidence/metrics6cross-victim-matched.json")
    require(victim["model_job"]==live["job"] and victim["class_actor_error_same_entry"] and victim["messages"],"missing fault trace")
    joined=load(audit_dir/"capacity-request-joins.json")
    up=effects["capacity.up"]
    require(joined["application"]==live["application"] and joined["model_job"]==live["job"] and
            joined["operation_id"]==up["receipt"]["operation_id"] and joined["new_replica"] in up["after"]["replicas"] and
            joined["new_replica"]["actor_id"] not in {r["actor_id"] for r in up["before"]["replicas"]} and
            joined["joins"] and all(r["sse_id"]=="chatcmpl-"+r["returned_http_id"] and r["output_tokens"]>0 for r in joined["joins"]),
            "no credential-free action/replica/request/Program join")
    entry("P7.3","credential-free joins across scaling receipt, replica log, HTTP/SSE and Program",
          dict(capacity_operation=joined["operation_id"],new_replica=joined["new_replica"]["replica_id"],
               completed_program_calls=joined["joins"],interrupted_http_id=victim["messages"][0]["matched_ids"][0],
               interrupted_replica=victim["victim"]["replica_id"]))
    from verify_supplement import check_reports
    supplement=audit_dir.parent/"release/evidence/maintenance6/raw"
    maintenance=check_reports(supplement)
    maintenance_manifest=load(supplement/"manifest.json")
    require(maintenance_manifest["private_run"]==target["private_run"] and maintenance["model_job"]!=live["job"] and
            installed["runtime"] in maintenance["model_job"],
            "maintenance visit is not a separate qualification on the same dedicated Runtime")
    extra=maintenance["checks"]
    for key,supplemental in (("P1.4","P1.native-autoscaling-conflict"),("P7.2","P7.controller-and-telemetry-alerts")):
        previous=out[key]
        require(extra[supplemental]["status"]=="PASS","supplemental raw facts do not satisfy "+key)
        entry(key,previous["label"],dict(**previous["observed"],maintenance_application=maintenance["application"],
              maintenance_job=maintenance["model_job"],real_maintenance_observation=extra[supplemental]))
    require(extra["P7.1"]["status"]=="PASS","dual-model Program and resource identity snapshot incomplete")
    out["P7.1"]["observed"]["dual_model_maintenance"]=extra["P7.1"]
    files["maintenance6/raw/manifest.json"]=hashlib.sha256((supplement/"manifest.json").read_bytes()).hexdigest()
    return dict(contract_sha256=hashlib.sha256((production/"ACCEPTANCE.yaml").read_bytes()).hexdigest(),artifact="9460 registered .6",
                application=live["application"],model_job=live["job"],runtime=p8["runtime"],scope=target["scope"],checks=out,
                inputs_sha256=files,additional_inputs_sha256={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in [cpu/"events.jsonl",cpu/"effects.jsonl",cpu/"journal.sqlite",cpu/"installed-core.json", audit_dir/"capacity-request-joins.json",audit_dir/"mixed-jobs.json",audit_dir/"active-program-preflight.json",audit_dir/"active-program-outcomes.json"]})


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("qualification",type=Path);a=p.parse_args()
    result=review(a.qualification,Path(__file__).resolve().parent)
    print(json.dumps(result,indent=2))
    raise SystemExit(0 if all(c["status"]=="PASS" for c in result["checks"].values()) else 2)
