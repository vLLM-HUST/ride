"""Verify scoped stream qualification from the client's frames, peer state and SQLite journal."""
import argparse
import json
from pathlib import Path
import sqlite3


def verify(condition, description):
    if not condition:
        raise ValueError(description)


def receipt(file):
    return json.loads(file.read_bytes())


def check_disk(path, expected):
    with sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True) as db:
        states = [json.loads(v) for v, in db.execute("select value from metadata") if v.startswith("{")]
    state, = [s for s in states if "unknown_requests" in s]
    verify(state["inflight"] == 0 and state["unknown_requests"] == expected, "persisted uncertainty or inflight mismatch")
    return {"inflight":state["inflight"], "unknown_requests":state["unknown_requests"]}


def verify_generation(s):
    verify(s["id"] and s["terminal_received"] and s["text"], "stream did not finish with returned content")
    verify(min(s["usage"]["completion_tokens"], s["usage"]["prompt_tokens"]) > 0, "missing model token usage")


def inspect(root, descriptor):
    sources = descriptor["source_sha256"]
    def load(name):
        return receipt(root / name)
    jobs = []
    for phase in ("precheck", "precheck-restarted"):
        evidence = load(phase + "-generations.json")
        accounting = load(phase + "-accounting.json")
        job = evidence["job"]
        verify(all(evidence["identity"]["ride_managed_original.py" if n=="upstream.py" else n]==h for n,h in sources.items()), "installed resource differs from release descriptor")
        verify(accounting["job"] == job and accounting["live_unknown"] == accounting["sqlite_unknown"] == accounting["inflight"] == 0,
               "normal completion left an ambiguous request")
        verify(set(evidence["responses"]) == {"chat", "program"}, "missing traffic path")
        for kind in ("chat","program"):
            res = evidence["responses"][kind]
            verify(res["text"] and min(res["usage"]["completion_tokens"],res["usage"]["prompt_tokens"])>0,"empty generation")
        verify(evidence["release"]["released"] is True, "Program release missing")
        jobs.append(job)
    verify(len(set(jobs))==2, "no restart")
    drain = load("precheck-program-drain.json")
    verify(drain["job"]==jobs[-1] and len(drain["turns"])==2,"drain scope or turn count differs")
    for turn in drain["turns"]:
        verify_generation(turn)
    verify(drain["before"]["observations"]["inflight_requests"]>0 and drain["before"]["observations"]["remaining_programs"]>0 and
           drain["during"]["state"]["phase"]=="draining" and not drain["during"]["observations"]["drained"] and
           drain["after"]["observations"]["drained"] and drain["release"]=={"program_id":drain["program"],"released":True}, "incomplete program drain")
    cancel = load("precheck-cancel-result.json")
    cancelled_job = cancel["job"]
    verify(cancelled_job not in jobs and not cancel["first_chunk"]["terminal_received"] and cancel["first_chunk"]["text"],
           "cancellation missing or shared journal")
    for phase,job in (("precheck-cancel",cancelled_job),("precheck",jobs[-1])):
        removed = load(phase+"-removed.json")
        verify(removed["job_id"]==job and removed["job_status"]=="STOPPED","qualification job still running or replaced")
        check_disk(root / (removed["id"]+".sqlite"),int(phase=="precheck-cancel"))
    check = cancel["journal"]
    verify(check["sqlite_unknown"]==check["live_unknown"]==1 and check["inflight"]==0,"cancellation evidence disagrees")
    order = load("precheck-release-order.json")
    trials = order["trials"]
    verify(order["job"]==cancelled_job and len(trials)==len({r["program"] for r in trials})==5,"release trial denominator")
    codes=[]
    for r in trials:
        verify_generation(r["generated"])
        verify(r["stream_locally_closed"] and not r["disconnect_forwarded"],"unverified cross-connection order")
        codes.append(r["http"])
    passed = all(r["http"]==200 and r["body"]=={"program_id":r["program"],"released":True} for r in trials)
    return dict(status="PASS" if passed else "FAIL", source_commit=descriptor["source_commit"],wheel=descriptor["sha256"],
                jobs=jobs, cancellation_job=cancelled_job,verified_program_turns=2, immediate_release_http=codes,
                early_close_unknown=1,successful_stream_unknown=0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture",type=Path)
    parser.add_argument("--descriptor-json",required=True)
    args=parser.parse_args()
    try:
        result=inspect(args.fixture,json.loads(args.descriptor_json))
    except (OSError,ValueError,KeyError,sqlite3.Error) as exc:
        result=dict(status="FAIL",error=f"{type(exc).__name__}: {exc}")
    print(json.dumps(result,indent=2))
    raise SystemExit(0 if result["status"]=="PASS" else 2)
