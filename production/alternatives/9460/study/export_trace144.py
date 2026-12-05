"""Copy and verify exact .7 trace qualification receipts without exporting private runtime configuration."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
from operate import DEPLOY,K,call


ALLOWED={"run.json","before.json","after.json","requests.jsonl","replica-access.json","exact-joins.json"}
SCRIPT="""
import base64,hashlib,json,re,sys
from pathlib import Path
base,run,attempt,runtime=sys.argv[1:]
assert re.fullmatch(r'ride-9460-private-[0-9a-f]{12}',run) and re.fullmatch(r'[a-z0-9-]{1,40}',attempt)
root=Path(base)/'trace-qualifications'/run/attempt
assert root.resolve()==root
manifest=json.loads((root/'run.json').read_bytes())
assert manifest['generation']==run and manifest['runtime']==runtime and manifest['sample_size']==144 and manifest['model']=='qwen-0.5b'
rows={}
for name in FILES:
    file=root/name
    if not file.is_file():continue
    assert not file.is_symlink() and file.stat().st_size<=20000000
    data=file.read_bytes()
    rows[name]=[hashlib.sha256(data).hexdigest(),base64.b64encode(data).decode()]
print(json.dumps(rows))
"""


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("destination",type=Path)
    p.add_argument("--expected-run",required=True)
    p.add_argument("--expected-runtime",required=True)
    p.add_argument("--attempt",required=True)
    a=p.parse_args()
    raw=call([*K,"get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"],capture_output=True)
    head,=json.loads(raw.stdout)["items"]
    if head["metadata"]["ownerReferences"][0]["uid"]!="d78af184-4292-470a-91a7-1b631a1de800":
        raise ValueError("different workspace owner")
    script="FILES="+repr(sorted(ALLOWED))+"\n"+SCRIPT
    result=call([*K,"exec","-i",head["metadata"]["name"],"-c","ray-head","--","python3","-",DEPLOY,
                 a.expected_run,a.attempt,a.expected_runtime],input=script.encode(),capture_output=True)
    src=json.loads(result.stdout)
    if not set(src)<=ALLOWED:raise ValueError("unexpected receipt")
    d=a.destination.resolve();d.mkdir(mode=0o700,parents=True,exist_ok=True)
    receipts={}
    for name,(hexdigest,encoded) in src.items():
        data=base64.b64decode(encoded,validate=True)
        if hashlib.sha256(data).hexdigest()!=hexdigest:raise ValueError("different original bytes")
        out=d/name
        if out.exists():
            if out.is_symlink() or out.read_bytes()!=data:raise ValueError("changed existing trace evidence")
        else:
            with out.open("xb") as f:f.write(data)
        receipts[name]=hexdigest
    print(json.dumps(dict(run=a.expected_run,runtime=a.expected_runtime,attempt=a.attempt,complete=set(src)==ALLOWED,
                          files=receipts),indent=2))


if __name__=="__main__":main()
