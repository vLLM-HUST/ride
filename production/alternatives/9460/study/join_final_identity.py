"""Join client, controller, Ray and device receipts to one frozen model Job and application."""
import argparse
import hashlib
import json
from pathlib import Path


def read(path):
    return json.loads(path.read_bytes())


def rows(path):
    return [json.loads(s) for s in path.read_text().splitlines()]


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def audit(folder, expected):
    version = read(folder/"request-candidate.json")
    require(version == expected, "release descriptor differs from the tested qualification")
    start = read(folder/"operate_dual-start.json")
    live = read(folder/"operate_dual-status.json")
    exercise = read(folder/"operate_mixed-freeze.json")["result"]
    study, generation, job, app = exercise["run"], exercise["private_run"], start["job_id"], live["application"]
    require(live["job"]==job and app.startswith(start["id"]+"-") and start["endpoint"]==live["endpoint"], "model ownership differs")
    commands=rows(folder/"operations.jsonl")
    expected_runtime,={cmd[cmd.index("--expected-runtime")+1] for item in commands
                       if "--expected-runtime" in (cmd:=item["command"]) and "--expected-generation" in cmd
                       and cmd[cmd.index("--expected-generation")+1]==generation}
    formal = folder/"completed-workload"
    post = folder/"after-teardown"
    chosen = read(formal/"mixed-plan.json")
    require(hashlib.sha256((formal/"mixed-plan.json").read_bytes()).hexdigest()==exercise["seal"],"frozen manifest differs")
    gates={}

    def gate(name, fn):
        try:
            gates[name]=dict(status="PASS",**fn())
        except FileNotFoundError as exc:
            gates[name]=dict(status="NOT RUN",missing=Path(exc.filename).name)
        except (ValueError,KeyError,IndexError,TypeError) as exc:
            gates[name]=dict(status="FAIL",reason=str(exc))

    def identity():
        count=0
        for root in (formal,post):
            manifest=read(root/"manifest.json")
            require((manifest["run"],manifest["study"],manifest["model_job"])==(generation,study,job),"export scope or owner changed")
            for name,sha in manifest["sha256"].items():
                path=root/name
                require(root.resolve() in path.resolve().parents and hashlib.sha256(path.read_bytes()).hexdigest()==sha,
                        "export file digest or origin differs")
                count+=1
        return dict(verified_file_hashes=count)

    def scoped_removal():
        started={}; stopped={}
        for role in ("request","kv","instance"):
            first=read(formal/"fixture"/(role+"-job.json"));started[role]=first["job_id"]
            current=first["job_id"]
            if role=="kv":
                replacement=read(formal/"fixture/kv-restarted-job.json")
                current=replacement["job_id"]
                require(current!=first["job_id"] and replacement["previous"]==first["job_id"],"KV restart did not replace the job")
            last=read(post/"fixture"/(role+"-removed.json"))
            require(last["id"]==first["id"] and last["job_id"]==current and last["job_status"]=="STOPPED","unmatched controller removal")
            stopped[role]=last["job_id"]
        return dict(started=started,stopped=stopped)

    def cancels():
        data=rows(post/"cancel-probe/events.jsonl")
        binding,=[e for e in data if e["event"]=="binding"]
        require((binding["run"],binding["application"],binding["model_job"])==(study,app,job),"cancel belongs to another model")
        abort,=[e for e in data if e["event"]=="client_closed"]
        logs,=[e for e in data if e["event"]=="engine_log_readback" and e["request_id"]==abort["request_id"]]
        matching=[m for n in logs["rows"] for m in n["matches"] if m["engine_request_id"].startswith(abort["response_id"])
                  and m["engine_request_id"] in m["message"] and "Aborted request" in m["message"] and len(m["raw_sha256"])==64]
        require(matching,"no correlated engine abort")
        after=[e for e in data if e["unix"]>abort["unix"] and e["event"] in ("done","response") and
               (e.get("usage") or e.get("body",{}).get("usage",{})).get("completion_tokens",0)>0]
        require(len({e["request_id"] for e in after})==4 and {e["model"] for e in after}==set(live["models"]),
                "missing post-cancel real calls")
        return dict(aborted_request=abort["request_id"],engine_log_lines=[m["raw_sha256"] for m in matching],subsequent_generations=4)

    def queue_cancel():
        w=post/"cancel-waiting";before,wait,after=(read(w/(n+".json")) for n in ("before","queued","after"))
        require(wait["active"]>0 and wait["waiting"]>0 and before["waiting"]==before["active"]==after["waiting"]==after["active"]==0 and
                before["selected"]==after["selected"] and before["unknown"]==after["unknown"],"queued request forwarded, unaccounted, or wait not observed")
        require(wait["telemetry"]=="WAITING_FOR_NEW_REPLICA_METRICS" and wait["active"]==1 and
                wait["waiting"]==1 and wait["selected"]==before["selected"],"cancel did not target the telemetry queue")
        revived,=rows(w/"restored.jsonl")
        require(revived["status"]==200 and revived["outcome"]=="ok" and revived["done"] and
                min(revived["usage"]["prompt_tokens"],revived["usage"]["completion_tokens"])>0,
                "Model did not complete after queued cancellation")
        up,down=read(w/"scale-up.json"),read(w/"scale-down.json")
        require([x["ready"] for x in (up["before"],up["after"],down["before"],down["after"])]==[1,2,2,1],
                "queue cancellation scope did not restore model capacity")
        return dict(request_id=wait["request_id"],telemetry=wait["telemetry"],unknown=after["unknown"],
                    subsequent_usage=revived["usage"],final_ready=down["after"]["ready"])

    def developer():
        events=read(folder/"p8.json")
        retired=read(folder/"p8-uninstalled.json")
        require(events["model_job"]==retired["model_job"]==job and events["generation"]==generation and
                events["runtime"]==retired["runtime_run_id"]==expected_runtime,"third-party workflow belongs to different model or runtime")
        e=events["events"];chats=[r for r in e if r["event"]=="chat"]
        require(len(chats)==2 and all(r["job"]==job and r["response"]["usage"]["completion_tokens"]>0 for r in chats),"missing model traffic")
        ack,=[r for r in e if r["event"]=="acknowledge"];restarted,=[r for r in e if r["event"]=="recovered"]
        require(ack["unauthorized_status"]==403 and ack["before"]["resource_version"]==ack["denied_readback"]["resource_version"] and
                ack["receipt"]==ack["replayed"]==restarted["replayed"] and not ack["after"]["state"]["pending"],"SDK permissions or replay mismatch")
        stopped=[r["job"] for r in e if r["event"]=="stop" and r["terminal"]=="STOPPED"]
        require(len(set(stopped))==2 and retired["controller"]["job_id"] in stopped and not retired["entry_points"] and
                len(retired["removed_installed_directories"])==2 and retired["generation"]["usage"]["completion_tokens"]>0,"package removal did not preserve inference")
        return dict(runtime=events["runtime"],stopped_jobs=stopped,post_uninstall_response=retired["generation"]["id"])

    def devices():
        stop=read(folder/"stopped.json");physical=read(folder/"released-drivers.json")
        require(stop["stopped_job"]==job and stop["application_absent"]==app and stop["available_npu"]==4 and
                physical["study"]==study and physical["private_run"]==generation,"targeted stop scope or resources differ")
        hosts=[(d["host"],d["pci"]) for d in physical["devices"]]
        require(len(set(hosts))==len(hosts)==4 and all(not d["processes"] and "No running processes" in d["raw"] for d in physical["devices"]),
                "incomplete idle physical readback")
        return dict(devices=hosts,application_absent=app)

    for name,fn in (("exported_evidence",identity),("three_mods_stopped",scoped_removal),("engine_cancel",cancels),
                    ("queued_cancel",queue_cancel),("third_party_sdk",developer),("application_removed_four_devices_idle",devices)):
        gate(name,fn)
    return dict(model_job=job,application=app,generation=generation,runtime=expected_runtime,study=study,request_wheel=expected["sha256"],
                manifest_sha256=exercise["seal"],trace_sha256=chosen["trace"],gates=gates)


if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__);cli.add_argument("folder",type=Path);cli.add_argument("descriptor",type=Path)
    a=cli.parse_args();result=audit(a.folder,read(a.descriptor));print(json.dumps(result,indent=2))
    raise SystemExit(0 if all(g["status"]=="PASS" for g in result["gates"].values()) else 2)
