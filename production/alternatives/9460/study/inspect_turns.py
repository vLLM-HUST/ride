"""Audit request and release outcomes against the exact frozen mixed trace (read-only)."""
from collections import Counter, defaultdict
import argparse
import hashlib
import json
from pathlib import Path


def read(path):
    with path.open() as f:
        return [json.loads(line) for line in f if line.strip()]


def inspect(root, seal):
    plan_file = root / "mixed-plan.json"
    trace_file = root / "mixed.jsonl"
    plan = json.loads(plan_file.read_bytes())
    assert hashlib.sha256(plan_file.read_bytes()).hexdigest() == seal
    assert hashlib.sha256(trace_file.read_bytes()).hexdigest() == plan["trace"]
    trace = read(trace_file)
    programs = read(root / "mixed-run/traffic/programs.jsonl")
    requests = read(root / "mixed-run/traffic/requests.jsonl")
    scheduled = {t["program_id"]: t for t in trace}
    tasks = {t["program_id"]: t for t in programs}
    assert len(scheduled) == len(trace) and len(tasks) == len(programs)
    assert tasks.keys() <= scheduled.keys()
    turns = defaultdict(list)
    assert len({r["request_id"] for r in requests}) == len(requests)
    for request in requests:
        assert request["program_id"] in scheduled
        turns[request["program_id"]].append(request)

    groups = {"chat": Counter(), "program": Counter()}
    bad = []
    for pid, task in tasks.items():
        recipe = scheduled[pid]
        assert task["kind"] == recipe["kind"]
        group = groups[task["kind"]]
        group["terminal_tasks"] += 1
        samples = sorted(turns[pid], key=lambda r: r["round"])
        assert len(samples) <= recipe["rounds"]
        assert [s["round"] for s in samples] == list(range(len(samples)))
        good = [r for r in samples if r["outcome"] == "ok" and r["input_tokens"] > 0 and
                r["output_tokens"] > 0 and r["output_text"] and
                r["arrival"] <= r["first_token"] <= r["last_token"]]
        group["verified_generations"] += len(good)
        group["request_records"] += len(samples)
        complete = len(good) == recipe["rounds"]
        released = task.get("release")
        valid_release = isinstance(released, dict) and released.get("released") is True and released.get("program_id") == pid
        if complete:
            group["completed_all_generations"] += 1
        if valid_release:
            group["confirmed_program_releases"] += 1
        if task["outcome"] == "completed":
            assert complete and (task["kind"] == "chat" or valid_release)
            group["complete_tasks"] += 1
        else:
            group["failed_tasks"] += 1
            bad.append(dict(program_id=pid, kind=task["kind"], error=task["error"], outcome=task["outcome"],
                            successful_generations=len(good), expected=recipe["rounds"], release=task.get("release"),
                            failed_requests=[{"id": r["request_id"], "outcome": r["outcome"]} for r in samples if r not in good]))

    return dict(manifest_sha256=seal, total_scheduled=len(trace), terminal_tasks=len(tasks), request_records=len(requests),
                terminal_denominator_complete=tasks.keys()==scheduled.keys(), groups={k:dict(v) for k,v in groups.items()},
                failures=bad)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study", type=Path)
    parser.add_argument("--manifest-sha256", required=True)
    args = parser.parse_args()
    report = inspect(args.study, args.manifest_sha256)
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["terminal_denominator_complete"] and not report["failures"] else 2)
