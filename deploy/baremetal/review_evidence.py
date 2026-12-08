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


def check(folder, gate):
    def load(name):
        return json.loads((folder / (name + ".json")).read_text())
    if gate == "first":
        original = load("experiment-a-first")
        identities = check_generation(original, 4, "qwen-half")
        audit = load("audit-a")
        expected = {r["request_id"] for r in original["requests"]}
        assigned = []
        assert len(audit["replicas"]) == len({r["gpu_uuid"] for r in audit["replicas"]}) == 4
        for r in audit["replicas"]:
            assert any((a, b) == (r["actor_id"], r["replica_id"]) for _, a, b in identities)
            physical = audit["source"][r["node_ip"]]
            assert physical["hostname"] == r["host"]
            assert any(p["in_project_image"] and p["gpu_uuid"] == r["gpu_uuid"] for p in physical["processes"])
            found = {i for i in expected if any(i in m["line"] and r["replica_id"] in m["line"] and "CALL chat OK" in m["line"] for m in physical["matches"])}
            assert found and found == set(r["request_ids"])
            assigned.extend(found)
        assert len(assigned) == len(expected) and set(assigned) == expected
    elif gate in ("repeat", "add"):
        left, right = ("experiment-a-first", "experiment-a-second") if gate == "repeat" else ("b-three", "b-four")
        a, b = load(left), load(right)
        prior = check_generation(a, 4 if gate == "repeat" else 3, "qwen-half")
        current = check_generation(b, 4, "qwen-half")
        assert prior == current if gate == "repeat" else prior < current
        assert a["app"] == b["app"] and a["mod"]["job_id"] == b["mod"]["job_id"]
    elif gate == "switch":
        check_generation(load("d-model"), 4, "qwen-onehalf")
    elif gate == "restore":
        check_generation(load("final-service"), 4, "qwen-half")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    parser.add_argument("gate", choices=["first", "repeat", "add", "switch", "restore"])
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run with assertions enabled")
    check(args.folder, args.gate)
    print("Accepted", args.gate)
