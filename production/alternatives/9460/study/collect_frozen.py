"""Export and verify a frozen manifest from the actively measured 9460 variant."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

from read_transport import retry
from operate import DEPLOY, HERE, K, REPO, call, install

SCRIPT = """
import json,sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from bridge import ARTIFACT,STUDY,TOOLS,VARIANT,check,current,read,sha
active,_=current(sys.argv[2])
root=STUDY/active['run']/'study'
receipt=read(ARTIFACT/active['run']/'binding-receipt.json')
check(receipt['native_owner']['runtime']==sys.argv[3] and sha(root/'binding.json')==receipt['binding_sha256'],'wrong scope')
sys.path.insert(0,str(TOOLS))
from campaign import validate_manifest
from measure import freeze
frozen=root/'frozen.json'
value=validate_manifest(read(frozen))
check(sha(frozen)==sys.argv[4] and value==freeze(root),'source bytes or actual calibration differ')
print(json.dumps({'binding':receipt['binding_sha256'],'variant':VARIANT,'manifest':frozen.read_text()}))
"""


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("destination",type=Path)
    p.add_argument("--expected-run",required=True)
    p.add_argument("--expected-runtime",required=True)
    p.add_argument("--manifest-sha256",required=True)
    args=p.parse_args()
    head,cap=retry(install)
    result=retry(lambda:call([*K,"exec","-i",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python","-",cap,
                 args.expected_run,args.expected_runtime,args.manifest_sha256],input=SCRIPT.encode(),capture_output=True))
    raw=json.loads(result.stdout)["manifest"].encode()
    if hashlib.sha256(raw).hexdigest()!=args.manifest_sha256:raise ValueError("local digest differs")
    value=json.loads(raw)
    if args.destination.exists():
        if args.destination.is_symlink() or args.destination.read_bytes()!=raw:raise ValueError("changed local manifest")
    else:
        with args.destination.open("xb") as f:f.write(raw)
    print(json.dumps(dict(sha256=args.manifest_sha256,base_rate=value["base_rate"],windows=len(value["jobs"]))))


if __name__=="__main__":
    main()
