"""Stream only immutable public stock-control evidence and independently recompute every paired result."""
import argparse
import io
import json
from pathlib import Path
import re
import sys
import tarfile
from bridge import ARTIFACT,HERE,STUDY,TOOLS,VARIANT,check,current,read,sha

SCOPE=r"prod-[a-f0-9]{16}"
KEY=r"(?:cal-[0-8]|r[0-2]-n[124]-m[0-8]-ray-default)"


def eligible(name):
    static={"completed.json","restored-proxy.json","post-calibration-proxy.json"}
    if name in static:return True
    profile,sep,sub=name.partition("/")
    if not sep or not re.fullmatch(r"(?:calibration-)?stock-proxy-[01]",profile):return False
    return (sub in {"protocol.json","checkpoint.json","study/binding.json"} or
            bool(re.fullmatch(KEY+r"-(?:classes|proxy|paired|scale)\.json",sub)) or
            bool(re.fullmatch(SCOPE+r"/(?:physical-before|physical-after|config|models|ready|job|head|proxy-before-model|npu-pods|npu-attestation)\.json",sub)) or
            bool(re.fullmatch(r"study/"+SCOPE+r"-identity\.json",sub)) or
            bool(re.fullmatch(r"study/"+KEY+r"/(?:(?:run|before|after|replica-access|npu-attestation)\.json|(?:requests|resources)\.jsonl)",sub)))


def main():
    p=argparse.ArgumentParser();p.add_argument("--expected-run",required=True);p.add_argument("--expected-runtime",required=True)
    args=p.parse_args()
    active,_=current(args.expected_run)
    home=ARTIFACT/active["run"]/"stock-controls";primary=STUDY/active["run"]/"study"
    done=read(home/"completed.json");seal=sha(primary/"frozen.json")
    check(done==dict(original_seal=seal,completed=162,modes=[0,1]),"stock campaign incomplete")
    checkpoint=read(primary.parent/"orchestration/checkpoint.json")
    check(checkpoint["study"]["runtime"]==args.expected_runtime and checkpoint["study"]["run"]==active["run"],"different observing runtime")
    sys.path.insert(0,str(TOOLS))
    from audit import batch
    from campaign import validate_manifest
    from measure import records,rows_for
    queue=[r for r in validate_manifest(read(primary/"frozen.json"))["jobs"] if r["arm"]=="ray-default"]
    check(len(queue)==81,"unexpected frozen native comparison")
    for mode in (0,1):
        profile=home/("stock-proxy-"+str(mode))
        check(read(profile/"protocol.json")["jobs"]==queue,"foreign stock schedule")
        for item in queue:
            key=item["key"];row=read(profile/(key+"-paired.json"))
            reqs=sorted(records(profile/"study"/key/"requests.jsonl"),key=lambda r:r["index"])
            inputs=list(rows_for(item["rate"],item["arrival_seconds"],item["seed"],item["key"]))
            check([{k:r[k] for k in inputs[0]} for r in reqs]==inputs,"wrong stock arrivals")
            check(row["stock"]==batch(profile/"study",item) and row["instrumented"]==batch(primary,item),"paired raw observations differ")
            h=read(profile/(key+"-proxy.json"))
            check(h["constant"]==bool(mode) and all(c["stock"] for c in read(profile/(key+"-classes.json"))),
                  "unverified stock dispatch")
    manifest=dict(candidate=VARIANT,runtime=args.expected_runtime,run=active["run"],original_seal=seal,
                  source_capsule=HERE.name,compared=162,files={})
    with tarfile.open(fileobj=sys.stdout.buffer,mode="w|gz",compresslevel=1) as archive:
        for path in sorted(home.rglob("*")):
            name=path.relative_to(home).as_posix()
            if not eligible(name):continue
            check(path.resolve()==path.absolute() and path.is_file(),"unsafe evidence path")
            st=path.stat()
            manifest["files"][name]=dict(bytes=st.st_size,sha256=sha(path))
            entry=tarfile.TarInfo(name);entry.size=st.st_size;entry.mode=0o600
            with path.open("rb") as f:archive.addfile(entry,f)
            check(path.stat().st_mtime_ns==st.st_mtime_ns,"evidence changed during read")
        raw=json.dumps(manifest,sort_keys=True).encode()
        entry=tarfile.TarInfo("manifest.json");entry.size=len(raw);entry.mode=0o600
        archive.addfile(entry,io.BytesIO(raw))


if __name__=="__main__":main()
