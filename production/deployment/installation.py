"""Verify pinned application wheels and install into a new operator virtual environment."""
import argparse
import hashlib
import importlib.metadata
import json
from pathlib import Path
import subprocess
import sys
import venv

ROOT = Path(__file__).resolve().parents[2]
REFERENCE = ROOT / "acceptance/framework-v01/release.json"
CANDIDATE = ROOT / "production/candidate-lock.json"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def pinned(path, expected):
    resolved = (ROOT / path).resolve()
    if not resolved.is_relative_to(ROOT) or digest(resolved) != expected:
        raise ValueError("Release artifact mismatch: " + str(path))
    return resolved


def wheels(lock):
    entries = lock["distributions"]
    required = ("ride_instance_controller-", "vllm_hust_thunderagent_controller-", "ride_serve_kv_mod-")
    if any(sum(name.startswith(prefix) for name in entries)!=1 for prefix in required):
        raise ValueError("Each official Mod must have exactly one pinned distribution")
    paths = []
    for filename, item in entries.items():
        path = pinned(item["path"], item["sha256"])
        if path.name != filename:
            raise ValueError("Mismatched distribution filename")
        paths.append(path)
    paths.append(pinned(lock["path"], lock["sha256"]))
    deps = ROOT / "acceptance/runs/v01-four-9455"
    locked = json.loads((deps / "wheel-lock.json").read_text())
    for name in locked:
        if name.startswith("thunderagent-"):
            paths.append(pinned((deps/"wheels"/name).relative_to(ROOT),locked[name]))
    return sorted(paths)


def install(dest, paths):
    if dest.exists():
        raise ValueError("Choose an unused directory for a clean installation")
    venv.EnvBuilder(with_pip=True,symlinks=True).create(dest)
    python = dest / "bin/python"
    subprocess.run([str(python),"-m","pip","--disable-pip-version-check","install","--no-index","--no-deps",
                    *map(str,paths)], check=True)
    check = """import importlib.metadata as md,json
from ride.sdk import RideClient
names=['ride-control-plane','ride-serve-kv-mod','ride-instance-controller','vllm-hust-thunderagent-controller','thunderagent']
plugins={e.name:e.value for e in md.entry_points(group='ride.controllers')}
assert {'request-throttling-managed','instance-serve-scaling','serve-kv'} <= set(plugins)
print(json.dumps({'versions':{n:md.version(n) for n in names},'plugins':plugins,'sdk':RideClient.__module__}))"""
    probe=subprocess.check_output([str(python),"-I","-c",check], text=True)
    return dict(artifacts={p.name:digest(p) for p in paths},observed=json.loads(probe))


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dest",type=Path)
    parser.add_argument("--candidate-lock",type=Path,default=CANDIDATE)
    args=parser.parse_args()
    print(json.dumps(install(args.dest,wheels(json.loads(args.candidate_lock.read_text()))),indent=2))
