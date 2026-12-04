"""Offline audit of MB0 traces, Serve access records, and released Python distributions."""
import argparse
import hashlib
import json
import math
import re
import statistics
import subprocess
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OLD = ROOT / "acceptance/runs/v01-four-9455"
FIXED = ROOT / "acceptance/framework-v01"
SHA = "e83d6ff1ef39034afb4dd074032f093bb6854840"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def mb0():
    result = {}
    schedules = {}
    long = []
    for stage, directory, prefix in (("old", OLD, "mb0-formal"), ("fixed", FIXED, "mb0-framework")):
        batches = []
        for host in ("tm1", "tm2", "tm4"):
            log = (OLD / f"ride-v01-mb0-formal-{host}.log").read_text().splitlines()
            files = sorted((directory / f"{prefix}-{host}").glob("*/*/requests.jsonl"))
            assert len(files) == 12
            for path in files:
                variant = path.parent.name
                arm = path.parent.parent.name
                run = json.loads(path.with_name("run.json").read_bytes())
                rows = [json.loads(line) for line in path.read_bytes().splitlines()]
                schedule = sorted((r["id"], r["offset"]) for r in rows), run["trace_sha256"]
                key = (host, arm, variant)
                if stage == "old":
                    schedules[key] = schedule
                else:
                    assert schedules[key] == schedule
                assert run["trace_sha256"] == digest(json.dumps(run["config"], indent=2).encode())
                assert len(rows) == len({r["id"] for r in rows}) == len(run["config"]["offsets"])
                successful = [r for r in rows if r["outcome"] == "ok"]
                assert all(r["usage"]["prompt_tokens"] == 512 and
                           r["usage"]["completion_tokens"] == 128 and r["output_sha256"]
                           for r in successful)
                end = sorted(r["end"] - r["offset"] for r in successful)
                elapsed = [r["end"] - r["dispatch"] for r in rows]
                batches.append(dict(host=host, arm=arm, variant=variant, total=len(rows),
                                    ok=len(successful), over30=sum(t >= 30 for t in elapsed),
                                    max_dispatch_s=max(elapsed), end_p95_s=end[math.ceil(len(end)*0.95)-1],
                                    trace=schedule[1], raw=str(path.relative_to(ROOT)), sha256=digest(path.read_bytes())))
                for r, duration in zip(rows, elapsed):
                    if stage != "old" or duration < 30 or arm != "model":
                        continue
                    access = {}
                    for role, action in (("OpenAiIngress", "POST .*? 200"), ("LLMServer:qwen", "CALL chat OK")):
                        pattern = re.compile(rf'ride-v01-mb0-model-[a-f0-9]+_{role} \S+ {re.escape(r["id"])} -- {action} ([\d.]+)ms')
                        access[role] = [(i, float(match[1])/1000) for i, text in enumerate(log, 1)
                                        if (match := pattern.search(text))]
                    long.append(dict(host=host, variant=variant, id=r["id"], dispatch_s=duration, access=access))
        result[stage] = batches
    paired = []
    for h in ("tm1", "tm2", "tm4"):
        by_arm = {r["arm"]: r for r in result["fixed"] if r["variant"] == "high-stream" and r["host"] == h}
        paired.append(100 * (by_arm["model"]["end_p95_s"] / by_arm["ray-default"]["end_p95_s"] - 1))
    result["fixed_high_stream_end_p95_change_pct"] = dict(by_tm1_tm2_tm4=paired, median=statistics.median(paired))
    result["original_managed_long_records"] = long
    return result


def packages(request_repo):
    core = json.loads((ROOT / "production/candidate-lock.json").read_bytes())
    request = json.loads((ROOT / "production/wheels/9460-request-metrics6.json").read_bytes())
    wheels = [next((OLD/"wheels").glob("ride_control_plane*.whl")), next((FIXED/"wheels").glob("ride_control_plane*.whl")),
              ROOT/core["path"], ROOT/"production/wheels"/request["wheel"]]
    artifacts = []
    for path in wheels:
        with zipfile.ZipFile(path) as wheel:
            name = "ride/serve_model.py" if "ride/serve_model.py" in wheel.namelist() else "thunderagent_controller_mod/serving/requests.py"
            source = wheel.read(name)
            artifacts.append(dict(path=str(path.relative_to(ROOT)),sha256=digest(path.read_bytes()),module=name,
                                  module_sha256=digest(source), readback=[line.strip() for line in source.decode().splitlines()
                                  if "probe_runtime" in line or "known = " in line or 'r["state"] ==' in line]))
    assert artifacts[-1]["sha256"] == request["sha256"] and artifacts[-2]["sha256"] == core["sha256"]
    path = "src/" + artifacts[-1]["module"]
    def show(commit, file):
        return subprocess.check_output(["git","-C",str(request_repo),"show",f"{commit}:{file}"])
    assert digest(show(request["source_commit"], path)) == artifacts[-1]["module_sha256"]
    successor = show(SHA, path)
    assert digest(successor) != artifacts[-1]["module_sha256"]
    return dict(wheels=artifacts, default_request=[w for w in core["distributions"] if "thunderagent" in w],
                successor=SHA, successor_module_sha256=digest(successor),
                successor_version=next(line for line in show(SHA,"pyproject.toml").decode().splitlines() if line.startswith("version = ")),
                successor_decision=next(line.strip() for line in successor.decode().splitlines() if "terminal.done if terminal" in line))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("request_repository", type=Path)
    args = parser.parse_args()
    print(json.dumps({"mb0":mb0(),"artifacts":packages(args.request_repository)}, indent=2))
