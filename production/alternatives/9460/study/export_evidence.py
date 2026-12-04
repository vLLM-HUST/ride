"""Copy allowed raw results with end-to-end SHA256 verification and exclusive destination creation."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from operate import DEPLOY,HERE,K,call,install


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path")
    parser.add_argument("destination",type=Path)
    parser.add_argument("--expected-run",required=True)
    parser.add_argument("--expected-binding",required=True)
    args=parser.parse_args()
    head,target=install({"evidence_reader.py":HERE/"evidence_reader.py"})
    command=[*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",target+"/evidence_reader.py",
             "--expected-run",args.expected_run,"--expected-binding",args.expected_binding,"--path",args.path]
    digest=hashlib.sha256()
    expected=None
    pos=0
    with NamedTemporaryFile(dir=args.destination.parent) as out:
        while True:
            proc=call([*command,"--offset",str(pos)],capture_output=True)
            page=json.loads(proc.stdout)
            if expected is None:expected=page["sha256"],page["size"]
            if (page["sha256"],page["size"])!=expected or page["path"]!=args.path or page["offset"]!=pos:
                raise RuntimeError("source or cursor changed")
            data=base64.b64decode(page["data"],validate=True)
            digest.update(data)
            pos+=len(data)
            if pos!=page["next_offset"] or pos>page["size"]:raise RuntimeError("invalid page")
            out.write(data)
            if pos==page["size"]:break
            if not data:raise RuntimeError("truncated page")
        if digest.hexdigest()!=expected[0]:raise RuntimeError("evidence digest mismatch")
        out.flush()
        os.fsync(out.fileno())
        os.link(out.name,args.destination)
    print(json.dumps(dict(private_run=args.expected_run,source=args.path,bytes=pos,sha256=expected[0])))


if __name__=="__main__":main()
