"""Run the sealed 324-window campaign using only the release operator's public CLI."""
import argparse
import base64
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from measure import PROTOCOL, F, check, digest, read

DEPLOYMENT = Path(__file__).resolve().parents[1] / "deployment"


def cli(program, *args):
    process = subprocess.run([sys.executable, str(DEPLOYMENT / program), *map(str, args)],
                             stdout=subprocess.PIPE, text=True)
    if process.returncode:
        raise RuntimeError(f"{program} exited {process.returncode}: {process.stdout[-2048:]}")
    return process.stdout


def dispatch(directory, run, op, tool, *args):
    result = json.loads(cli("check.py", directory, "--expected-run", run, "--operation", op,
                            "--tool", tool, "--", *args))
    check(result.get("status") == "SUCCEEDED", "qualification did not succeed")
    return result


def manifest(directory, run, seal):
    contents = bytearray()
    while True:
        response = dispatch(directory, run, f"matrix-seal-{len(contents)}", "export",
                            "frozen.json", "--offset", len(contents), "--limit", 262144)["export"]
        check(response["sha256"] == seal and response["path"] == "frozen.json"
              and response["offset"] == len(contents), "export manifest identity changed")
        part = base64.b64decode(response["data"], validate=True)
        contents.extend(part)
        check(len(contents) == response["next_offset"] <= response["size"], "invalid export page")
        if len(contents) == response["size"]:
            break
        check(part, "truncated manifest")
    check(hashlib.sha256(contents).hexdigest() == seal, "formal manifest seal mismatch")
    return validate_manifest(json.loads(contents))


def validate_manifest(data):
    expected = []
    for i, seed in enumerate(F["seeds"]):
        order = F["arms"][i:] + F["arms"][:i]
        for replicas in F["replicas"]:
            for m, multiple in enumerate(F["rate_grid_multipliers"]):
                for arm in order:
                    expected.append((f"r{i}-n{replicas}-m{m}-{arm}", seed, arm, replicas, multiple * data["base_rate"]))
    observed = [(j["key"], j["seed"], j["arm"], j["replicas"], j["rate"]) for j in data["jobs"]]
    check(data["protocol"] == digest(PROTOCOL) and observed == expected and len(expected) == 324,
          "unexpected matrix schedule")
    return data


def save(path, state):
    tmp = path.with_suffix(".next")
    with tmp.open("w") as stream:
        json.dump(state, stream, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(tmp, path)


def generation(directory):
    raw = read(directory / "state.json")
    if raw["current"]:
        key = raw["current"]["capsule"]
        check(re.fullmatch("[a-f0-9]{64}", key), "invalid capsule")
        release = read(directory / (key + ".json"))
        check(hashlib.sha256(json.dumps(release, sort_keys=True, separators=(",", ":")).encode()).hexdigest() == key,
              "capsule identity changed")
        return raw, release["profile"]
    return raw, {}


def switch(directory, journal, state, shape, candidate_lock):
    prev = state["run"]
    current, profile = generation(directory)
    intent = state.get("switch")
    if intent:
        check(intent["from"] == prev and intent["to"] == shape, "checkpoint switch differs")
    elif profile.get("shape") == shape:
        check(current["current"]["run"] == prev and not current["pending"], "active generation changed")
        return
    else:
        check(current["current"]["run"] == prev and not current["pending"], "unexpected pending operation")
        state["switch"] = {"from": prev, "to": shape, "capsule": current["current"]["capsule"]}
        save(journal, state)
    if current["pending"]:
        pending = current["pending"]
        check(pending["action"] == "switch" and pending["old"]["run"] == prev, "another release operation is active")
        target = read(directory / (pending["target"]["capsule"] + ".json"))["profile"]
        check(target["shape"] == shape and target["campaign"] == state["campaign"], "unexpected switch target")
        cli("release.py", "resume", directory)
    elif current["current"]["run"] == prev:
        args = ["switch", directory, "--expected-run", prev, "--shape", shape]
        if candidate_lock:
            args.extend(["--candidate-lock", candidate_lock])
        cli("release.py", *args)
    current, profile = generation(directory)
    check(not current["pending"] and current["previous"] == state["switch"]["capsule"] and profile["shape"] == shape
          and profile["campaign"] == state["campaign"], "maintenance switch identity mismatch")
    state["run"] = current["current"]["run"]
    state.pop("switch")
    save(journal, state)


def execute(directory, expected_run, seal, candidate_lock):
    path = directory / "matrix.json"
    with (directory / "matrix.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        current, profile = generation(directory)
        if path.exists():
            state = read(path)
            check(state["initial_run"] == expected_run and state["seal"] == seal
                  and state["campaign"] == current["campaign"], "checkpoint identity differs")
        else:
            check(not current["pending"] and current["current"]["run"] == expected_run
                  and profile["shape"] == "native", "initial native binding required")
            state = dict(seal=seal, initial_run=expected_run, run=expected_run, campaign=current["campaign"],
                         study=str(Path(profile["shared"])/"production"/current["campaign"]/"study"),
                         completed=[], receipts={}, verified=[])
            save(path, state)
        study = state["study"]
        if state.get("switch"):
            switch(directory, path, state, state["switch"]["to"], candidate_lock)
        current, _ = generation(directory)
        check(not current["pending"] and current["current"]["run"] == state["run"], "release generation changed")
        jobs = manifest(directory, state["run"], seal)["jobs"]
        done = state["completed"]
        check(done == [j["key"] for j in jobs[:len(done)]], "checkpoint is not a frozen schedule prefix")
        for job in jobs[len(done):]:
            key, arm = job["key"], job["arm"]
            switch(directory, path, state, "native" if arm == "ray-default" else "capacity", candidate_lock)
            run = state["run"]
            if run not in state["verified"]:
                dispatch(directory, run, "matrix-bind", "binding", "verify", study)
                state["verified"].append(run)
                save(path, state)
            model_args = ["--model", "qwen-0.5b",
                          "--tokenizer", "/models/Qwen2.5-0.5B-Instruct"]
            if arm == "ride-request":
                model_args.extend(["--endpoint", "http://127.0.0.1:18701"])
            for op, tool, args in [
                ("prepare", "capacity_arm", ["prepare", study, "--key", key, "--manifest-sha256", seal]),
                ("measure", "measure", ["run", study, "--key", key, "--manifest-sha256", seal, *model_args]),
                ("access", "access_records", [study+"/"+key]),
                ("remove", "capacity_arm", ["remove", study, "--key", key]),
            ]:
                operation = op+"-"+key
                # check.py returns the existing immutable receipt after a disconnect. No raw file is overwritten.
                result = dispatch(directory, run, operation, tool, *args)
                old = state["receipts"].get(operation)
                receipt = dict(run=run, result=result)
                check(old is None or old == receipt, "operation receipt drift")
                state["receipts"][operation] = receipt
                save(path, state)
            done.append(key)
            save(path, state)
            print(f"{len(done)}/{len(jobs)} {key}", flush=True)
        result = dispatch(directory, state["run"], "matrix-audit", "audit", study, seal)
        state["audit"] = result
        save(path, state)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("state", type=Path)
    parser.add_argument("--expected-run", required=True, help="initial frozen native run (same on resume)")
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--candidate-lock", type=Path)
    args = parser.parse_args()
    check(re.fullmatch("[a-f0-9]{64}", args.manifest_sha256), "invalid seal")
    execute(args.state, args.expected_run, args.manifest_sha256, args.candidate_lock)
