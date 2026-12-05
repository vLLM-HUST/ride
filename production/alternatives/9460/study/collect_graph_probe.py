"""Export only immutable receipts from the stocked graph probe of the locked candidate."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import sys

from read_transport import retry
from operate import DEPLOY, K, call, install

FILES = ("model-job.json", "application-owner.json", "effective-stock-engine.json", "requests.json",
         "graph-replay.json", "physical-before.json", "physical-after.json", "failure.json")

REMOTE = """
import base64, hashlib, json, os, re, sys
from pathlib import Path
capsule, expected, runtime = sys.argv[1:]
base = Path('/workspace/home/ride-production-260')
active = json.loads((base/'active.json').read_bytes())
assert expected == active['run'] and re.fullmatch(r'ride-9460-private-[0-9a-f]{12}', expected)
path = Path(capsule)/'p6-candidate.json'
assert path.resolve() == path and path.parent.parent == base/'p6-capsules'
source = json.loads(path.read_bytes())
assert source['engine_profile']['engine_kwargs']['compilation_config']['cudagraph_mode'] == 'FULL_DECODE_ONLY'
candidate = hashlib.sha256(path.read_bytes()).hexdigest()
root = base/'p6-candidates'/candidate/expected/'stock-graph-probe'
assert root.resolve() == root and root.stat().st_uid == os.getuid()
job = json.loads((root/'model-job.json').read_bytes())
assert job['runtime'] == runtime and job['private_run'] == expected and job['profile'] == source['engine_profile']
rows = {}
for name in FILES:
    p = root/name
    if not p.exists(): continue
    assert p.resolve() == p and p.stat().st_uid == os.getuid() and p.stat().st_size < 4000000
    raw = p.read_bytes()
    json.loads(raw)
    rows[name] = [hashlib.sha256(raw).hexdigest(), base64.b64encode(raw).decode()]
print(json.dumps({'candidate':candidate, 'private_run':expected, 'runtime':runtime,'files':rows}))
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--expected-run", required=True)
    parser.add_argument("--expected-runtime", required=True)
    args = parser.parse_args()
    head, capsule = retry(install)
    script = "FILES = " + repr(FILES) + "\n" + REMOTE
    result = retry(lambda:call([*K, "exec", "-i", head, "-c", "ray-head", "--", DEPLOY + "/venv/bin/python",
                   "-", capsule, args.expected_run, args.expected_runtime], input=script.encode(), capture_output=True))
    row = json.loads(result.stdout)
    dest = args.destination.resolve()
    dest.mkdir(mode=0o700, parents=True, exist_ok=True)
    hashes = {}
    for name, (digest, encoded) in row.pop("files").items():
        data = base64.b64decode(encoded, validate=True)
        if name not in FILES or hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("Unexpected or corrupt receipt")
        path = dest / name
        if path.exists():
            if path.is_symlink() or path.read_bytes() != data:
                raise ValueError("Changed local receipt")
        else:
            with path.open("xb") as out:
                out.write(data)
        hashes[name] = digest
    print(json.dumps(dict(**row, files=hashes, complete=set(hashes)==set(FILES)-{"failure.json"}), indent=2))


if __name__ == "__main__":
    os.umask(0o077)
    main()
