"""Mirror append-only compressed observer rows without scheduling extra inference or a Ray Job."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import zlib

from operate import DEPLOY,HERE,K,call
from publish_graph7 import GEN,OUT,RUNTIME

SOURCE="""import os,sys
from pathlib import Path
p=Path(sys.argv[1]);offset=int(sys.argv[2])
if p.is_symlink():raise ValueError('unexpected link')
if p.exists():
 if offset>p.stat().st_size:raise ValueError('source truncated')
 with p.open('rb') as f:
  f.seek(offset);sys.stdout.buffer.write(f.read(4*1024*1024))
"""


def members(data):
    while data:
        d=zlib.decompressobj(31)
        raw=d.decompress(data)
        if not d.eof:return
        row=json.loads(raw)
        if row["run"]!=GEN or row["runtime"]!=RUNTIME or not isinstance(row["replicas"],list):
            raise ValueError("different engine observer identity")
        size=len(data)-len(d.unused_data)
        yield data[:size]
        data=d.unused_data


def main():
    if (OUT/"USER_STOP.json").exists():raise SystemExit("This campaign was stopped by its owner.")
    while not (OUT/"handoff-published.json").is_file():time.sleep(30)
    variant=json.loads((OUT/"bootstrap-submit.json").read_bytes())["variant"]
    source=f"{DEPLOY}/p6-candidates/{variant}/{GEN}/engine-timeline.jsonl.gz"
    target=OUT/"engine-timeline.jsonl.gz";journal=OUT/"engine-timeline-transfers.jsonl"
    no_growth_since=time.monotonic()
    while True:
        offset=target.stat().st_size if target.exists() else 0
        try:
            pods=json.loads(call([*K,"get","pods","-l","ray.io/cluster=ray-admin-myc-ride-prod-260,ray.io/node-type=head","-o","json"],capture_output=True).stdout)
            head,=[p["metadata"]["name"] for p in pods["items"] if not p["metadata"].get("deletionTimestamp") and
                   any(r["uid"]=="d78af184-4292-470a-91a7-1b631a1de800" for r in p["metadata"]["ownerReferences"])]
            raw=call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python","-c",SOURCE,source,str(offset)],capture_output=True).stdout
        except (subprocess.CalledProcessError,json.JSONDecodeError):
            time.sleep(60);continue
        chunk=b"".join(members(raw))
        if chunk:
            no_growth_since=time.monotonic()
            with target.open("ab") as f:f.write(chunk)
            with journal.open("a") as f:
                print(json.dumps(dict(epoch=time.time(),offset=offset,bytes=len(chunk),sha256=hashlib.sha256(chunk).hexdigest())),file=f)
        if not chunk and time.monotonic()-no_growth_since>180:
            status=subprocess.run([sys.executable,str(HERE/"start_engine_observer.py")],capture_output=True)
            with (OUT/"engine-observer-recovery.jsonl").open("a") as f:
                record=dict(epoch=time.time(),exit_code=status.returncode)
                if not status.returncode:record.update(json.loads(status.stdout))
                print(json.dumps(record),file=f)
            no_growth_since=time.monotonic()
        if (OUT/"final-handoff.json").is_file() and not raw:break
        time.sleep(2 if len(chunk)>3*1024*1024 else 120)


if __name__=="__main__":
    os.umask(0o077)
    main()
