"""Read back the real resource owner before permitting the queued P6 driver to acquire four cards."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
AREA = HERE.parent
sys.path.insert(0, str(AREA / "release"))
from final_service import api_jobs
from workspace_identity import inspect


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder", type=Path)
    folder = p.parse_args().folder.resolve()
    validator = ("from publish_graph7 import GEN, MANAGER, RUNTIME, source_receipt; "
                 "import json,sys; from pathlib import Path; "
                 "print(json.dumps([GEN, MANAGER, RUNTIME, source_receipt(Path(sys.argv[1]))]))")
    generation, manager, runtime, candidate = json.loads(subprocess.check_output(
        [sys.executable, "-c", validator, str(folder)], cwd=AREA / "study"))
    expected = sorted([manager, "ride-p6-bootstrap-aaf2ac4617c8-d880f4c6ea98",
                       "ride-stock-controls-aaf2ac4617c8-d880f4c6ea98"])
    placement = inspect(generation)
    got = api_jobs(expected, placement)
    if got["active"] != expected or got["apps"] or set(got["bound"].values()) != {"RUNNING"}:
        raise RuntimeError(f"unexpected live Jobs or Serve applications: {got}")
    inv = json.loads(subprocess.check_output([sys.executable, str(AREA / "audit/check_retirement_inventory.py"), generation, manager, runtime]))
    invalid = [row for row in inv["resources"] if row["registered_state"] not in ("STOPPED", "FAILED", "SUCCEEDED") or
               row["registered_state"] != row["ray_state"] or row["validation"] not in ("bound-terminal", "observer-specific-precondition")]
    if invalid or inv["apps"] or not inv["resources"]:
        raise RuntimeError(f"registered owner failed reconciliation: {invalid}")
    physical = json.loads(subprocess.check_output([sys.executable, str(AREA / "control/read_devices.py"), "--expected-run", generation,
                         "--target", str(folder / "completed-workload/mixed-target.json"), "--require-idle"]))
    if not physical["idle"] or len(physical["devices"]) != 4 or any(row["processes"] for row in physical["devices"]):
        raise RuntimeError("physical device still occupied")
    proof = {"schema": "ride.9460.p5-to-p6/v1", "source": candidate, "runtime": runtime, "management_job": manager,
             "generation": generation, "jobs": got, "registered": inv, "physical": physical, "placement": placement, "window_returned": True, "handoff_to": "graph7", "released": True}
    with (folder / "for-p6-owner.pending").open("x") as f:
        json.dump(proof, f, indent=2)
    (folder / "for-p6-owner.pending").rename(folder / "for-p6-owner.json")
    print(hashlib.sha256((folder / "for-p6-owner.json").read_bytes()).hexdigest())


if __name__ == "__main__":
    main()
