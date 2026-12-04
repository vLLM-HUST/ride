"""Recompute frozen calibration, paired results, and GPU time from client records and Ray samples."""
import hashlib
import json
import math
from pathlib import Path
from statistics import median

directory = Path(__file__).resolve().parent


def p95(values):
    return sorted(values)[math.ceil(0.95 * len(values)) - 1]


def audit(run):
    plan = json.loads((directory / "bench-plan.json").read_text())
    events = [json.loads(line) for line in (run / "effects.jsonl").read_text().splitlines()]
    assert events[0]["data"]["plan"] == plan
    rows = []
    for event in events:
        if event["event"] != "trial":
            continue
        data = event["data"]
        result = data["result"]
        seed = str(result["seed"])
        trace = (directory / f"trace-{seed}.jsonl").read_bytes()
        assert hashlib.sha256(trace).hexdigest() == result["trace_sha256"] == plan["trace_hashes"][seed]
        programs, requests, samples = (data[k] for k in ("programs", "requests", "samples"))
        expected = {r["program_id"]:r for r in map(json.loads, trace.splitlines())}
        assert len(programs) == len(expected) and {p["program_id"] for p in programs} == set(expected)
        assert len({r["request_id"] for r in requests}) == len(requests) == result["observation"]["arrived"]
        assert all(r["program_id"] in expected for r in requests)
        elapsed = []
        on_time = 0
        for p in programs:
            identifier = p["program_id"]
            record = expected[identifier]
            assert record["offset"] == p["arrived_at"]
            turns = sorted((r for r in requests if r["program_id"] == identifier), key=lambda r:r["round"])
            assert [r["round"] for r in turns] == list(range(len(turns)))
            assert all(r["request_id"] == f'{identifier}-{r["round"]}' for r in turns)
            for r in turns:
                if r["outcome"] == "ok":
                    assert r["output_tokens"] > 0 and r["input_tokens"] > 0 and r["output_text"]
                    assert r["arrival"] <= r["first_token"] <= r["last_token"] <= p["terminal_at"]
            done = sum(r["outcome"] == "ok" for r in turns)
            assert done == p["rounds_done"]
            if p["outcome"] == "completed":
                assert done == record["rounds"]
            seconds = p["terminal_at"] - record["offset"]
            elapsed.append(seconds)
            met = p["outcome"] == "completed" and seconds <= plan["deadline"]
            assert met == p["deadline_met"]
            on_time += met
        start, end = result["start"], result["end"]
        assert end - start == plan["slo_denominator_seconds"]
        assert samples[0]["t"] <= start and samples[-1]["t"] > end - 3
        assert all(0 <= s["ready"] <= 2 and 0 <= s["reserved"] <= 2 for s in samples)
        assert all(0 < b["t"]-a["t"] < 5 for a,b in zip(samples,samples[1:]))
        reserved = sum(max(0, min(b["t"],end)-max(a["t"],start))*a["reserved"]
                       for a,b in zip(samples,samples[1:]+[{"t":end}]))
        assert abs(reserved-result["gpu_seconds"]) < 0.001
        assert on_time == result["on_time"] and p95(elapsed) == result["p95"]
        first_two = next((s["t"] - start for s in samples if s["ready"] == 2 and s["t"] >= start), None)
        pending_gpu_seconds = sum(max(0,min(b["t"],end)-max(a["t"],start))*max(0,a["reserved"]-a["ready"])
                                  for a,b in zip(samples,samples[1:]+[{"t":end}]))
        last_output = max((r["last_token"] for r in requests if r["last_token"] is not None),default=None)
        first_token_latencies = [r["first_token"] - r["arrival"] for r in requests if r["first_token"] is not None]
        rows.append(dict(ttft_p95=p95(first_token_latencies) if first_token_latencies else None,
                         batch_seconds=max(p["terminal_at"] for p in programs),
                         first_two_ready_seconds=first_two,last_output_seconds=last_output,
                         reserved_gpu_seconds_without_ready=pending_gpu_seconds,label=result["label"],seed=int(seed),arm=result["arm"],
                         parameters=result["parameters"],arrivals=len(programs),requests=len(requests),
                         failed_programs=sum(p["outcome"]!="completed" for p in programs),
                         on_time=on_time,goodput=on_time/(end-start),gpu_seconds=reserved,
                         p95=p95(elapsed),ready_peak=max(s["ready"] for s in samples),
                         target_peak=max(s["target"] for s in samples),
                         input_tokens=sum(r["input_tokens"] or 0 for r in requests),
                         output_tokens=sum(r["output_tokens"] or 0 for r in requests)))
    grid = plan["calibration_grid"]
    cals = rows[:len(grid)]
    assert [r["parameters"] for r in cals] == grid
    chosen = min(cals,key=lambda r:(-r["on_time"],r["gpu_seconds"],r["p95"]))
    selected, = [e["data"] for e in events if e["event"]=="selected"]
    assert chosen["label"] == selected["label"]
    formal = rows[len(grid):]
    expected = [(seed,arm) for seed,order in zip(plan["seeds"],plan["orders"]) for arm in order]
    assert [(r["seed"],r["arm"]) for r in formal] == expected
    assert all(r["parameters"]==chosen["parameters"] for r in formal if r["arm"]=="native")
    by_arm = {a:[r for r in formal if r["arm"]==a] for a in plan["orders"][0]}
    comparisons = {}
    for arm in ["fixed1","fixed2","native"]:
        pairs = [dict(seed=a["seed"],goodput_ratio=a["goodput"]/b["goodput"],
                      gpu_ratio=a["gpu_seconds"]/b["gpu_seconds"])
                 for a,b in zip(by_arm["ride"],by_arm[arm])]
        gr,dr = (median(p[k] for p in pairs) for k in ("goodput_ratio","gpu_ratio"))
        comparisons[arm]=dict(pairs=pairs,goodput_ratio=gr,gpu_ratio=dr,
                              numerical_threshold_met=(gr>=1.10 and dr<=1.05 or gr>=.95 and dr<=.90))
    writer_actions={}
    for event in events:
        if event["event"]!="writer_log":
            continue
        log=[json.loads(line) for line in event["data"].splitlines() if line.startswith("{")]
        identity=log[0]
        label=identity["application"].removeprefix("ride-")
        assert any(t["label"]==label and t["arm"]=="ride" for t in formal)
        actions=[]
        for item in log[1:]:
            receipt=item["receipt"]
            assert receipt["status"]=="ACCEPTED" and receipt["before"]["application"]==identity["application"]
            actions.append(dict(unix=item["unix"],active=item["observation"]["active"],target=receipt["target"]))
        writer_actions[label]=actions
    assert set(writer_actions)=={r["label"] for r in by_arm["ride"]}
    assert json.loads((run/"job.json").read_text())["status"]=="SUCCEEDED"
    return dict(writer_actions=writer_actions,calibration=cals,chosen=chosen["parameters"],formal=formal,comparisons=comparisons,
                workload="two bursts; complete MB3 S1–S4 not run")


if __name__=="__main__":
    import sys
    run=directory/sys.argv[1]
    (run/"audit.json").write_text(json.dumps(audit(run),indent=2)+"\n")
