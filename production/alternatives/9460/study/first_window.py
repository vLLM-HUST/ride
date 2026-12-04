"""Independently reconcile the first formal window against physical hardware, request logs and the frozen trace."""
import argparse
import json
import sys
from bridge import STUDY,TOOLS,check,current,read,sha

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--expected-run",required=True)
    p.add_argument("--expected-binding",required=True)
    p.add_argument("--manifest-sha256",required=True)
    a=p.parse_args()
    active,_=current(a.expected_run)
    directory=STUDY/active["run"]
    root=directory/"study"
    check(sha(root/"binding.json")==a.expected_binding and sha(root/"frozen.json")==a.manifest_sha256,"different measurement")
    sys.path.insert(0,str(TOOLS))
    from campaign import validate_manifest
    from audit import batch
    from measure import freeze
    frozen=validate_manifest(read(root/"frozen.json"))
    check(freeze(root)==frozen,"calibration raw bytes changed")
    first=frozen["jobs"][0]
    completion=read(directory/"9460-formal.json")
    check(completion["seal"]==a.manifest_sha256 and completion["completed"][:1]==[first["key"]],"first formal operation incomplete")
    summary=batch(root,first)
    record={f:sha(root/first["key"]/f) for f in ("requests.jsonl","resources.jsonl","replica-access.json","run.json","before.json","after.json","npu-attestation.json")}
    print(json.dumps(dict(private_run=active["run"],binding=a.expected_binding,manifest=a.manifest_sha256,
                          job=first["key"],verified=summary,evidence_sha256=record),indent=2))
