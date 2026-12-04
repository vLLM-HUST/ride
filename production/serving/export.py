"""Read bounded pages of frozen experiment evidence from an owned campaign."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re

from measure import check

ARM=r"r[0-2]-n[124]-m[0-8]-(?:ray-default|ride-off|ride-noop|ride-request)"
BATCH=r"(?:cal-[0-8]|"+ARM+r")"
ALLOWED=[
    r"(?:frozen|binding|production-audit|mixed-plan|mixed-target)\.json",r"mixed\.jsonl",
    r"prod-[a-f0-9]{16}-identity\.json",
    BATCH+r"/(?:run|before|after|replica-access|runtime|npu-attestation)\.json", BATCH+r"/(?:resources|requests)\.jsonl",
    r"setup-"+ARM+r"/(?:arm|capacity|ready-capacity|activate|request-health|native-scale)\.json",
    r"setup-request-preflight/(?:activate|request-health|arm)\.json",
    r"mixed-cal-[0-8]?[0-9]/(?:trace\.jsonl|before\.json|after\.json|mixed-target\.json)",
    r"mixed-cal-[0-8]?[0-9]/traffic/(?:run\.json|requests\.jsonl|programs\.jsonl)",
    r"mixed-run/(?:effects\.jsonl|dynamic-audit\.json|traffic/(?:run\.json|requests\.jsonl|programs\.jsonl))",
]


def page(root,relative,offset,limit):
    check(any(re.fullmatch(pattern,relative) for pattern in ALLOWED),"file not exportable")
    check(0<=offset and 0<=limit<=256*1024,"invalid bounded page")
    path=root/relative
    check(root.resolve() in path.resolve().parents and not any((root.joinpath(*Path(relative).parts[:i])).is_symlink() for i in range(len(Path(relative).parts)+1)),"unexpected evidence symlink")
    with path.open("rb") as stream:
        before=os.fstat(stream.fileno())
        sha=hashlib.sha256()
        for chunk in iter(lambda:stream.read(1024*1024),b""):sha.update(chunk)
        check(offset<=before.st_size,"offset outside file")
        stream.seek(offset);raw=stream.read(limit)
        after=os.fstat(stream.fileno())
        check((before.st_mtime_ns,before.st_size)==(after.st_mtime_ns,after.st_size),"file changed during read")
    return dict(path=relative,offset=offset,next_offset=offset+len(raw),size=before.st_size,
                sha256=sha.hexdigest(),data=base64.b64encode(raw).decode())


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("file");p.add_argument("--offset",type=int,default=0);p.add_argument("--limit",type=int,default=65536)
    a=p.parse_args()
    campaign=Path(os.environ["RIDE_CAMPAIGN_DIR"])
    check(campaign.is_dir() and not campaign.is_symlink() and campaign.stat().st_uid==os.getuid() and campaign.stat().st_mode&0o077==0,
          "invalid private campaign")
    print("RIDE_EXPORT "+json.dumps(page(campaign/"study",a.file,a.offset,a.limit),separators=(",",":")))
