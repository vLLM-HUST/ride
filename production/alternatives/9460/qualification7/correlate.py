"""Read the log of the exact failed call and the live Request journal while its model is still running."""
import argparse
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
CONTROL = HERE.parent / "control"
sys.path.insert(0, str(CONTROL))
from operate import KUBE, invoke


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    folder = args.folder.resolve()
    binding = json.loads((folder / "binding.json").read_bytes())["result"]
    job = json.loads((folder / "model-start.json").read_bytes())["job_id"]
    if binding["private_run"] != "ride-9460-private-aaf2ac4617c8" or not job.endswith("-cde8929f"):
        raise ValueError("unexpected private qualification")
    pods = json.loads(invoke(KUBE + ["get", "pods", "-l", "ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head", "-o", "json"]).stdout)
    head, = [p["metadata"]["name"] for p in pods["items"] if p["status"]["phase"] == "Running"]
    remote = KUBE + ["exec", "-i", head, "-c", "ray-head", "--", "/workspace/home/ride-production-260/venv/bin/python", "-"]
    scoped = ["--generation", binding["private_run"], "--study", binding["run"], "--model-job", job]
    checks = [
        ("live-fault-ledger", HERE.parent / "study/inspect_live_incomplete.py", [binding["root"], job]),
        ("fault-request-log-correlation", CONTROL / "read_fault_requests.py", scoped),
        ("ingress-fault-entry-lines", CONTROL / "read_ingress_failures.py", scoped),
    ]
    failed = []
    for name, script, argv in checks:
        try:
            result = invoke(remote + argv, script.read_bytes())
            row = json.loads(result.stdout)
            with (folder / (name + ".json")).open("x") as out:
                json.dump(row, out, indent=2)
        except Exception as exc:
            failed.append((name, type(exc).__name__, getattr(exc, "returncode", None)))
    if failed:
        raise RuntimeError(f"Missing readbacks {failed}")


if __name__ == "__main__":
    main()
