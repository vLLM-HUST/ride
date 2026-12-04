"""Read a bounded page of a named developer or cancellation qualification receipt."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import stat

RECEIPTS={"p3-cancel":"p3-cancel/events.jsonl","third-party-uninstall":"developer/uninstall-readback.json"}


def read_page(scope,run,key,offset,limit):
    if (scope.name!=run or scope.is_symlink() or scope.stat().st_uid!=os.getuid()
            or scope.stat().st_mode&0o077 or not 0<=limit<=262144 or offset<0):
        raise ValueError("Owned release generation and bounded page required")
    relative=RECEIPTS[key]
    target=scope/"results"/relative
    if any(p.is_symlink() for p in [target,target.parent,scope/"results"]):
        raise ValueError("Unexpected symlink in qualification evidence")
    with target.open("rb") as stream:
        before=os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_uid!=os.getuid() or offset>before.st_size:
            raise ValueError("Invalid result file or offset")
        digest=hashlib.file_digest(stream,"sha256").hexdigest()
        stream.seek(offset)
        data=stream.read(limit)
        after=os.fstat(stream.fileno())
    if (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):
        raise ValueError("Evidence changed during export")
    return dict(run=run,path="results/"+relative,sha256=digest,size=before.st_size,offset=offset,
                next_offset=offset+len(data),data=base64.b64encode(data).decode())


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt",choices=sorted(RECEIPTS))
    parser.add_argument("--expected-run",required=True)
    parser.add_argument("--offset",type=int,default=0)
    parser.add_argument("--limit",type=int,default=65536)
    args=parser.parse_args()
    print("RIDE_EXPORT "+json.dumps(read_page(Path(os.environ["RIDE_RUN_DIR"]),args.expected_run,args.receipt,args.offset,args.limit)))
