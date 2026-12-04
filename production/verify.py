"""Verify the offline release checkpoint. A GPU release requires a separate clean ceremony."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
PROD = ROOT / "production"


def read(path):
    return json.loads(path.read_text())


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def matches(actual, expected, name):
    if actual != expected:
        raise ValueError(f"Mismatch: {name}")


def audit(script, *args):
    return json.loads(subprocess.check_output([sys.executable, PROD / "review" / script, *args], cwd=ROOT))


def verify():
    contract = read(PROD / "ACCEPTANCE.yaml")
    ledger = read(PROD / "EVIDENCE.json")
    matches(digest(PROD / "ACCEPTANCE.yaml"), (PROD / "ACCEPTANCE.sha256").read_text().split()[0], "frozen criteria")
    matches(ledger["contract_sha256"], digest(PROD / "ACCEPTANCE.yaml"), "ledger revision")
    lock = read(PROD / "candidate-lock.json")
    for artifact in [lock, *lock["distributions"].values()]:
        matches(digest(ROOT / artifact["path"]), artifact["sha256"], artifact["path"])
    sdk = audit("audit_sdk.py", PROD / "review/evidence/rc2-uninstall")
    matches(sdk, read(PROD / "review/evidence/rc2-audit.json"), "independent SDK lifecycle")
    matches(audit("audit_prior.py"), read(PROD / "review/evidence/prior-recomputed.json"), "original GPU records")
    cpu = read(PROD / "evidence/p7-live-cpu.json")
    for phase, expected in [("before",0), ("ready",1), ("removed",0)]:
        snapshot = cpu[phase]
        matches(snapshot["deployments"]["Echo"]["ready"], expected, phase)
        matches(bool(snapshot["alerts"]), expected == 0, phase + " alarms")
    for flag, cardinality in [(0,2),(1,1)]:
        trace=read(PROD / f"evidence/p3-cpu-{flag}.json")
        rows=trace["rows"]
        matches([r["index"] for r in rows],list(range(48)),"single-ingress arrivals")
        matches(len({r["node"] for r in rows}),cardinality,"single-ingress node distribution")
        matches(len({r["actor"] for r in rows}),cardinality,"single-ingress actor distribution")
    fence = read(PROD / "review/evidence/rc4-fence.json")["scenarios"]
    matches(fence["pending_read_cancel_twice"]["reset_allowed_during_unfinished_cleanup"],False,"pending engine cancellation")
    matches(fence["none"]["after"],"allowed","completed stream")
    for fault in ("early_close","stream_failure","open_failure"):
        matches(fence[fault]["ordinary"],[["token"]],fault+" normal generation")
        if fence[fault]["later"]=="allowed":
            raise ValueError("Interrupted replica accepted destructive maintenance")
    for name in contract["required"]:
        rows = ledger["gates"][name]["assertions"]
        matches([row["criterion"] for row in rows],contract["checks"][name]["assertions"],name)
        for row in rows:
            if row["status"] == "PASS":
                raise ValueError("This offline verifier cannot authenticate live production assertions")
    for path, expected in ledger["files"].items():
        matches(digest(ROOT / path), expected, path)
    return {"contract": ledger["contract_sha256"], "verified_locked_packages": 1+len(lock["distributions"]),
            "sdk_jobs":sdk["ray_jobs"], "evidence_files":len(ledger["files"]), "hardware_release":"INCOMPLETE"}


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline",action="store_true",help="exit zero for checkpoint integrity and raw offline checks only")
    args=parser.parse_args()
    print(json.dumps(verify(),indent=2))
    sys.exit(0 if args.offline else 3)
