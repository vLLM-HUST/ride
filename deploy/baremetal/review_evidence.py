"""Reconcile archived data-plane responses with physical and Ray state."""
import argparse
import json
from pathlib import Path


def check_generation(record, count, model):
    replicas = record["capacity"]["replicas"]
    assert record["capacity"]["ready"] == len(replicas) == count
    assert len({r["node_id"] for r in replicas if r["state"] == "RUNNING"}) == count
    assert record["mod"]["ready"] and record["mod"]["job_status"] == "RUNNING"
    requests = record["requests"]
    assert len(requests) == len({r["request_id"] for r in requests}) == 32
    assert len({r["response"]["id"] for r in requests}) == len(requests)
    for row in requests:
        completion = row["response"]
        assert completion["model"] == model
        assert completion["usage"]["completion_tokens"] > 0
        assert completion["choices"][0]["message"]["content"].strip()
    return {(r["node_id"], r["actor_id"], r["replica_id"]) for r in replicas}


def check_devices(original, audit, identities):
    expected = {r["request_id"] for r in original["requests"]}
    assigned = []
    assert len(audit["replicas"]) == len({r["gpu_uuid"] for r in audit["replicas"]}) == len(identities)
    for r in audit["replicas"]:
        assert any((a, b) == (r["actor_id"], r["replica_id"]) for _, a, b in identities)
        physical = audit["source"][r["node_ip"]]
        assert physical["hostname"] == r["host"]
        assert any(p["in_project_image"] and p["gpu_uuid"] == r["gpu_uuid"] for p in physical["processes"])
        found = {i for i in expected if any(i in m["line"] and r["replica_id"] in m["line"] and "CALL chat OK" in m["line"] for m in physical["matches"])}
        assert found and found == set(r["request_ids"])
        assigned.extend(found)
    assert len(assigned) == len(expected) and set(assigned) == expected


def check(folder, gate):
    def load(name):
        return json.loads((folder / (name + ".json")).read_text())
    if gate == "first":
        original = load("experiment-a-first")
        identities = check_generation(original, 4, "qwen-half")
        audit = load("audit-a")
        check_devices(original, audit, identities)
    elif gate in ("repeat", "add"):
        left, right = ("experiment-a-first", "experiment-a-second") if gate == "repeat" else ("b-three", "b-four")
        a, b = load(left), load(right)
        prior = check_generation(a, 4 if gate == "repeat" else 3, "qwen-half")
        current = check_generation(b, 4, "qwen-half")
        if gate == "repeat":
            assert prior == current
        else:
            assert prior < current
            check_devices(a, load("audit-b-three"), prior)
            check_devices(b, load("audit-b-four"), current)
        assert a["app"] == b["app"] and a["mod"]["job_id"] == b["mod"]["job_id"]
    elif gate == "scale":
        import re
        previous = {r["gpu_uuid"]: {p["pid"] for p in r["device_processes"]} for r in load("audit-a")["replicas"]}
        def devices(name):
            snapshot = load(name)["nodes"]
            assert len(snapshot) == 4 and all(n["rc"] == 0 for n in snapshot)
            return {gpu: int(pid) for n in snapshot for gpu, pid in re.findall(r"(GPU-[a-f0-9-]+), (\d+),", n["out"])}
        low = devices("c-two-physical")
        high = devices("c-four-physical")
        assert len(low) == 2 and set(high) == set(previous)
        assert all(high[g] in previous[g] for g in low)
        assert all(high[g] not in previous[g] for g in set(high) - set(low))
        for name, target in (("two", 2), ("four", 4)):
            lines = (folder / ("c-scale-" + name + ".log")).read_text().splitlines()
            observations = [json.loads(l) for l in lines if l.startswith('{"application":')]
            assert observations[-1]["ready"] == observations[-1]["target"] == target
            assert len(observations[-1]["replicas"]) == target
    elif gate == "fault":
        original = load("experiment-a-second")
        recovery = load("c-recovery")
        check_generation(recovery, 4, "qwen-half")
        assert recovery["app"] == original["app"]
        assert recovery["mod"]["job_id"] == original["mod"]["job_id"]
        lines = (folder / "c-replica-fault.log").read_text().splitlines()
        fault, = (json.loads(l) for l in lines if l.startswith('{"fault":'))
        before = {r["actor_id"] for r in fault["before"]["replicas"]}
        after = {r["actor_id"] for r in fault["after"]["replicas"]}
        assert len(before) == len(after) == 4 and len(before & after) == 3
        assert fault["fault"]["actor_id"] in before - after
        assert original["nodes"].keys() == recovery["nodes"].keys()
        changed = [ip for ip in original["nodes"] if original["nodes"][ip]["node_id"] != recovery["nodes"][ip]["node_id"]]
        assert len(changed) == 1
        assert any(r["node_ip"] == changed[0] for r in recovery["capacity"]["replicas"])
    elif gate in ("switch", "restore"):
        label, model = ("d-model", "qwen-onehalf") if gate == "switch" else ("final-service", "qwen-half")
        record = load(label)
        identities = check_generation(record, 4, model)
        check_devices(record, load("audit-" + label), identities)
        assert [m["id"] for m in load(label + "-catalog")["data"]] == [model]



if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    parser.add_argument("gate", choices=["first", "repeat", "add", "scale", "fault", "switch", "restore"])
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run with assertions enabled")
    check(args.folder, args.gate)
    print("Accepted", args.gate)
