"""Reconcile 9460 official Mod and reliability clauses directly from frozen hardware runs."""
import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PRODUCTION = ROOT.parents[1]
sys.path.insert(0,str(ROOT/"study"))
from inspect_mixed import audit as audit_mix
from p4_accept import audit as audit_scale


def report():
    inputs = {}
    def bytes_(p):
        value=p.read_bytes()
        inputs[str(p.relative_to(PRODUCTION))]=hashlib.sha256(value).hexdigest()
        return value
    def read(p):return json.loads(bytes_(p))
    def rows(p):return [json.loads(line) for line in bytes_(p).splitlines()]
    assertions=read(PRODUCTION/"ACCEPTANCE.yaml")
    sections=next(v for v in assertions.values() if isinstance(v,dict) and "P4" in v)
    checks={}
    def add(gate,status,**facts):
        section,index=gate.split(".")
        checks[gate]=dict(assertion=sections[section]["assertions"][int(index)-1],status=status,**facts)
    ev=ROOT/"control/evidence/recovered-9460/metrics6cross"
    base=ev/"completed-workload"
    run=base/"mixed-run"
    target=read(base/"mixed-target.json")
    trace=rows(base/"mixed.jsonl")
    tasks=rows(run/"traffic/programs.jsonl")
    requests=rows(run/"traffic/requests.jsonl")
    timing=read(run/"traffic/run.json")
    start=timing["started_unix"]
    plan=read(base/"mixed-plan.json")
    seal=read(ev/"operate_mixed-freeze.json")["result"]["seal"]
    audit=audit_mix(base,seal)
    effects={r["operation"]:r for r in rows(run/"effects.jsonl")}
    def detail(name):return effects[name]["effect"]
    admission=detail("request.hold_and_release")
    activate=admission["receipt"]["recorded_at"]-start
    eligible=[]
    by_program={r["program_id"]:r for r in tasks}
    for r in requests:
        program=by_program[r["program_id"]]
        if program["kind"]=="program" and r["arrival"]<activate and r["first_token"]>activate and r["outcome"]=="ok":
            eligible.append(dict(program=r["program_id"],request=r["request_id"],arrival=r["arrival"],first_token=r["first_token"],
                                 output_tokens=r["output_tokens"],released=program["release"]["released"]))
    assert eligible and admission["before"]["state"]["phase"]=="inactive" and admission["after"]["state"]["phase"]=="active"
    assert admission["receipt"]["result"]["activated"] and admission["after"]["state"]["job_id"]==target["model_job"]
    one=ROOT/"release/evidence/maintenance6/raw/single-program"
    init,queued,act,generated,release,inspection=[read(one/(f+".json")) for f in
        ("initial","queued","activate","generation","released","program-inspector")]
    identifier=queued["program_id"]
    assert identifier==init["program_id"]==generated["program_id"]==release["receipt"]["program_id"]
    assert init["phase"]=="inactive" and not any(init["counts"].values())
    assert queued["counts"]["waiting_requests"]==1 and not queued["received_content"] and queued["counts"]["active_requests"]==0
    assert generated["submitted_unix"]<=queued["observed_unix"]<=act["receipt"]["recorded_at"]<generated["first_token_unix"]
    assert act["receipt"]["result"]["activated"] and generated["done"] and generated["usage"]["completion_tokens"]>0
    assert generated["sse_id"]=="chatcmpl-"+generated["response_request_id"] and release["receipt"]["released"] and not any(release["counts"].values())
    assert identifier in [p["program_id"] for p in inspection["program_objects"]]
    add("P4.1","PASS",formal_programs=eligible,formal_activate_s=activate,qualification_application=inspection["application"],
        isolated_program=identifier,queue_depth=queued["counts"]["waiting_requests"],accepted_at=act["receipt"]["recorded_at"],
        first_token_at=generated["first_token_unix"],response_request_id=generated["response_request_id"],tokens=generated["usage"],
        final_counts=release["counts"],scope="Same .6 package, separate dual-model qualification Job. Sole waiting Program independently joined to generation and release.")
    kv=detail("kv.reset")
    samples=[]
    for s in kv["samples"]:
        h=s["after"]["hits"]-s["before"]["hits"];q=s["after"]["queries"]-s["before"]["queries"]
        assert q==s["usage"]["prompt_tokens"] and s["before"]["replica_id"]==s["after"]["replica_id"]==kv["receipt"]["result"]["replica"]
        samples.append(dict(hit_tokens=h,queried_tokens=q,output_tokens=s["usage"]["completion_tokens"],seconds=s["end"]-s["start"]))
    assert samples[0]["hit_tokens"]>=128 and samples[1]["hit_tokens"]==0 and samples[2]["hit_tokens"]>=128
    assert kv["before"]["replicas"]==kv["after"]["replicas"] and kv["receipt"]["result"]["guarded"]
    windows=read(ROOT/"study/mixed-evidence/metrics6cross-action-windows.json")["actions"]
    win={x["action"]:x for x in windows}
    assert win["kv.reset"]["positive_token_streams"]>0 and timing["model"]=="qwen-7b" and kv["before"]["deployment"]=="LLMServer:qwen-0_5b"
    add("P4.2","PASS",guarded_target=kv["before"]["deployment"],traffic_model=timing["model"],replica=kv["receipt"]["result"]["replica"],
        action_s=kv["action_seconds"],guarded_engine_s=kv["receipt"]["result"]["elapsed_s"],warm_cold_rewarm=samples,
        cold_minus_rewarm_s=samples[1]["seconds"]-samples[2]["seconds"],scope="One measured cold refill (379 input tokens); no repeat-based speedup claim.")
    cap=ROOT/"recovery/generation3/metrics6-p4-observation"
    original=read(cap/"original.json")
    for name in original:
        assert read(cap/name)==original[name]
    scale=audit_scale(cap)
    assert len(scale["hardware"])==4 and len(scale["retired_live_streams"])>0
    origin=read(cap/"point-0.json")["serve"]
    add("P4.3","PASS",application=origin["application"],deployment=origin["deployment"],ready=scale["ready"],
        stream_routes_by_replica=dict(Counter(scale["replica_requests"].values())),streams_on_retired_during_down=len(scale["retired_live_streams"]),
        physical_devices=[{k:d[k] for k in ("host","pci","uid","processes")} for d in read(cap/"physical-after.json")],
        identity_scope="Authorized Ascend physical host + PCI identity; uid here is Kubernetes Pod UID, not NVIDIA GPU UUID.")
    sdk=read(ev/"p8.json"); stop=read(ev/"p8-independent.json");uninstall=read(ev/"p8-uninstalled.json")
    assert sdk["model_job"]==uninstall["model_job"]==target["model_job"] and len([x for x in sdk["events"] if x["event"]=="registration"])==2
    stopped=[x["job"] for x in stop["observations"] if x.get("status")=="STOPPED"]
    assert len(set(stopped))==2 and uninstall["entry_points"]==[] and uninstall["controller"]["probe_error"]=="AdapterNotInstalled"
    assert uninstall["generation"]["usage"]["completion_tokens"]>0 and len(uninstall["removed_installed_directories"])==2
    add("P4.4","PASS",third_party="readiness-history",stopped_jobs=stopped,uninstalled=uninstall["removed_installed_directories"],
        surviving_model_tokens=uninstall["generation"]["usage"]["completion_tokens"],qualification_install_restored=uninstall["restored_fixture"])
    assert audit["complete_denominator"] and audit["all_60_minutes_busy"] and len(trace)==len(tasks)==1997
    assert len({r["program_id"] for r in trace})==len(tasks) and all(r["rounds"]==3 for r in trace if r["kind"]=="program")
    add("P5.1","PASS",duration_s=plan["length"],busy_minutes=audit["successful_minutes"],scheduled=len(trace),
        terminal=len(tasks),task_outcomes=audit["task_outcomes"],request_outcomes=audit["request_outcomes"])
    assert all(e["mechanism"]=="PASS" and e["overlapped_by_successful_traffic"] for e in audit["effects"])
    add("P5.2","PASS",operations=[dict(name=k,overlapping_client_lifetimes=win[k]["application_client_lifetimes"],
        overlapping_output_streams=win[k]["positive_token_streams"]) for k in effects],
        scope="Admission held before first tokens; other control windows contain successful generation, including qwen-7b throughout isolated qwen-0.5b KV reset.")
    restart=detail("mod.restart");replace=detail("replica.replace")
    assert restart["before"]["state"]==restart["after"]["state"] and restart["replayed"]==kv["receipt"]
    unchanged=[]
    for row in rows(ev/"p7-mixed-inspector.jsonl"):
        snapshot=row["snapshot"];small=snapshot["deployments"]["LLMServer:qwen-0_5b"]
        assert small["ready"]==1 and small["replicas"][0]["actor_id"]==kv["before"]["replicas"][0]["actor_id"]
        unchanged.append({"time_s":row["actual_offset"],"ready":small["ready"],"actor":small["replicas"][0]["actor_id"]})
    post=[r for r in rows(ev/"after-teardown/cancel-probe/events.jsonl") if r["event"]=="done"]
    assert {r["model"] for r in post}=={"qwen-0.5b","qwen-7b"} and all(r["usage"]["completion_tokens"]>0 for r in post)
    add("P5.3","PASS",controller_exit=restart["exited"]["job_status"],replay_revision=restart["after"]["state"],victim_actor=replace["killed_actor_id"],
        replica_recovered=replace["after"]["ready"],unaffected_replica_samples=unchanged,post_teardown_generation=[r["model"] for r in post],
        limit="Second model Ready and actor identity observed during faults; dual-model inference independently observed afterwards.")
    failed=[r for r in requests if r["outcome"]!="ok"]
    assert len(failed)==1 and not failed[0]["saw_done"] and not failed[0]["saw_usage"] and failed[0]["first_token"] is not None
    match=read(ROOT/"study/mixed-evidence/metrics6cross-victim-matched.json")
    assert match["class_actor_error_same_entry"] and match["victim"]["actor_id"]==replace["killed_actor_id"] and any(failed[0]["response_request_id"] in m["matched_ids"] for m in match["messages"])
    accounting=read(ev/"request-state-after-workload.json")["accounting"]
    releases=[r["release"] for r in tasks if r["kind"]=="program"]
    assert all(x and x["released"] for x in releases) and not any(accounting[k] for k in ["active_requests","waiting_requests","active_programs"])
    add("P5.4","FAIL",complete_denominator=len(tasks),release_confirmed=len(releases),active_requests=accounting["active_requests"],
        active_programs=accounting["active_programs"],waiting_requests=accounting["waiting_requests"],reported_unknown=accounting["unknown_requests"],
        truncated_request=failed[0]["request_id"],http_request=failed[0]["response_request_id"],victim=match["victim"],
        scope="Single injected loss directly attributed; released Programs and action effects reconciled. Candidate miscounted interrupted SSE as known. Frozen final review also requires zero failures.")
    bootstrap_receipt=read(ROOT/"audit/official-mods-capacity-checkpoint.json")
    assert bootstrap_receipt["bound"] and not bootstrap_receipt["frozen_sha256"] and bootstrap_receipt["calibrated"]==0
    add("P3.2","NOT RUN",as_of=bootstrap_receipt["observed"],capacity_scope=bootstrap_receipt["calibration_scope"],observed_ready=scale["ready"],four_replica_request_joins=len(scale["replica_requests"]),
        observed_routing_evidence="P4 width-four named streams and mixed width-two scale-to-request joins are complete.",
        remaining="P6 source: same single-ingress 1/2/4 NPU offered-load levels, per-ID replica joins at each width and sustained capacity calculation. P4 targeted streams alone do not determine any sustainable capacity.")
    return dict(artifact="9460 Request .6",scope=target["scope"],runtime=sdk["runtime"],integrated_application=target["application"],
                mechanism_only_application=origin["application"],checks=checks,inputs_sha256=inputs)


if __name__=="__main__":
    print(json.dumps(report(),indent=2))
