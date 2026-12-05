"""Export public before/after, stream and proxy readbacks of the .7 qualification."""
import base64
import hashlib
import json
from pathlib import Path
from operate import DEPLOY,K,call
from publish_graph7 import GEN,OUT,RUNTIME
from read_transport import retry


def main():
    base=["binding-receipt.json","native-server-class.json","native-proxy-readback.json","request-chat.json","replacement-chat.json","replacement.json"]
    files=base+[f"{d}/{n}-exporter.json" for d in ("late-attach","replacement-engine") for n in ("initial","late")]
    files += ["sse-drain/"+n+".json" for n in ("settled","drain-readback","drain-receipt")]
    files += [f"sse-drain/stream-{i}-{kind}.json" for i in range(8) for kind in ("program","chat")]
    files += ["stock-controls/post-calibration-proxy.json"]
    for mode in (0,1):
        for window in sorted((OUT/"window-originals"/f"calibration-stock-proxy-{mode}").glob("cal-*")):
            for kind in ("classes","proxy","paired"):
                files.append(f"stock-controls/calibration-stock-proxy-{mode}/{window.name}-{kind}.json")
    candidate=json.loads((OUT/"bootstrap-submit.json").read_bytes())["variant"]
    source="""
import json,hashlib,base64,sys
from pathlib import Path
root=Path(sys.argv[1]);binding=json.loads((root/'binding-receipt.json').read_bytes())
assert binding['private_run']==sys.argv[2] and binding['native_owner']['runtime']==sys.argv[3]
ret={}
for key in json.loads(sys.argv[4]):
 p=root/key;assert p.resolve()==p and p.is_file()
 data=p.read_bytes();ret[key]=[hashlib.sha256(data).hexdigest(),base64.b64encode(data).decode()]
print(json.dumps(ret))
"""
    command=[*K,"exec","ray-admin-myc-ride-prod-260-head-vxcw8","-c","ray-head","--",DEPLOY+"/venv/bin/python","-c",source,
             f"{DEPLOY}/p6-candidates/{candidate}/{GEN}",GEN,RUNTIME,json.dumps(files)]
    records=retry(lambda:json.loads(call(command,capture_output=True).stdout))
    if set(records)!=set(files):raise ValueError("different file set")
    hashes={}
    for name,(expected,raw) in records.items():
        data=base64.b64decode(raw,validate=True)
        if hashlib.sha256(data).hexdigest()!=expected:raise ValueError("different source bytes")
        path=OUT/"qualification"/name;path.parent.mkdir(parents=True,exist_ok=True)
        if path.exists() and path.read_bytes()!=data:raise ValueError("existing file differs")
        if not path.exists():
            with path.open("xb") as f:f.write(data)
        hashes[name]=expected
    print(json.dumps(hashes,sort_keys=True,indent=2))


if __name__=="__main__":main()
