"""Recount completed, locally mirrored windows. The release audit adjudicates final eligibility."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import sys

from mirror_windows import FILES, GROUPS, WINDOW

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "serving"))
from audit import access_counts
from measure import records, read, summary


def progress(mirror, journal=None):
    seals = defaultdict(dict)
    for seal in records(journal or mirror / "transfers.jsonl"):
        group, key, name = (seal[field] for field in ("group", "key", "file"))
        if group not in GROUPS or not WINDOW.fullmatch(key) or name not in FILES:
            raise ValueError("Unexpected entry in mirror journal")
        previous = seals[group, key].setdefault(name, seal["sha256"])
        if previous != seal["sha256"]:
            raise ValueError("Conflicting checksums for one window")
    windows = []
    for (group, key), files in sorted(seals.items()):
        if set(files) != FILES:
            continue
        folder = mirror / group / key
        for name, expected in files.items():
            if hashlib.sha256((folder / name).read_bytes()).hexdigest() != expected:
                raise ValueError(f"Damaged mirrored file: {group}/{key}/{name}")
        meta = read(folder / "run.json")
        if meta["key"] != key:
            raise ValueError("Run key disagrees with mirror")
        metrics = summary(folder)
        before, after = (read(folder / f"{when}.json") for when in ("before", "after"))
        ready = {r["replica_id"]: r for r in before["replicas"] if r["state"] == "RUNNING"}
        if (before["epoch"] != after["epoch"] or len(ready) != meta["replicas"]
                or ready.keys() != {r["replica_id"] for r in after["replicas"] if r["state"] == "RUNNING"}):
            raise ValueError("Deployment changed during the window")
        requests = {r["request"] for r in records(folder / "requests.jsonl") if r["outcome"] == "ok"}
        routing_error = None
        try:
            counts = access_counts(read(folder / "replica-access.json")["servers"], meta["application"],
                                   meta["deployment"], requests, ready)
        except ValueError as error:
            routing_error = str(error)
            counts = None
        windows.append(dict(group=group, key=key, phase=meta["phase"], arm=meta["arm"], seed=meta["seed"],
                            replicas=meta["replicas"], counts=counts, routing_error=routing_error, **metrics))
    return dict(routing_failures=sum(w["routing_error"] is not None for w in windows),
                calibration_windows=sum(w["phase"]=="calibration" for w in windows),
                primary_formal_windows=sum(w["group"]=="primary" and w["phase"]=="formal" for w in windows),
                stock_formal_windows=sum(w["group"] in ("stock-proxy-0","stock-proxy-1") for w in windows),
                windows=windows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mirror", type=Path)
    parser.add_argument("--journal", type=Path, help="Pinned transfer journal for an offline checkpoint")
    args = parser.parse_args()
    result = progress(args.mirror, args.journal)
    print(json.dumps(result, indent=2))
    raise SystemExit(2 if result["routing_failures"] else 0)
