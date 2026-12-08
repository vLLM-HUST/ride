"""Cache content-addressed OCI blobs locally with resumable HTTPS transfers."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import re
import subprocess
from urllib.parse import urlparse


def pull(repo, manifest_digest, cache, laboratory):
    if not re.fullmatch(r"[a-f0-9]{64}",manifest_digest):raise ValueError("Manifest SHA-256 required")
    url=urlparse(repo)
    if url.scheme!="https" or url.username or url.password or url.query or url.fragment:raise ValueError("HTTPS repository required")
    base=url.scheme+"://"+url.netloc+"/v2"+url.path.rstrip("/")
    args=["curl","-fsSL","--noproxy","*","--connect-timeout","10","--retry","3"]
    if laboratory:args.append("--insecure")
    raw=subprocess.check_output(args+[base+"/manifests/sha256:"+manifest_digest])
    if hashlib.sha256(raw).hexdigest()!=manifest_digest:raise ValueError("Manifest integrity failure")
    folder=cache/"blobs"/"sha256"
    folder.mkdir(parents=True,exist_ok=True)
    obj=json.loads(raw)
    def fetch(entry):
        algo,h=entry["digest"].split(":")
        if algo!="sha256" or not re.fullmatch("[0-9a-f]{64}",h):raise ValueError("Invalid blob identity")
        out=folder/h
        def ok(p):
            if not p.exists() or p.stat().st_size!=entry["size"]:return False
            sha=hashlib.sha256()
            with p.open("rb") as stream:
                for block in iter(lambda:stream.read(4<<20),b""):sha.update(block)
            return sha.hexdigest()==h
        if ok(out): return
        part=folder/(h+".part")
        for attempt in range(4):
            status=subprocess.run(args+["-C","-","-o",str(part),base+"/blobs/"+entry["digest"]])
            if ok(part):
                part.replace(out)
                print("verified",entry["size"],h,flush=True)
                return
            if status.returncode==33 or (part.exists() and part.stat().st_size>=entry["size"]):part.unlink(missing_ok=True)
        raise RuntimeError("Blob incomplete: "+h)
    list(ThreadPoolExecutor(3).map(fetch,[obj["config"],*obj["layers"]]))
    (folder/manifest_digest).write_bytes(raw)
    (cache/"oci-layout").write_text('{"imageLayoutVersion":"1.0.0"}')
    (cache/"index.json").write_text(json.dumps({"schemaVersion":2,"manifests":[
        {"mediaType":obj["mediaType"],"digest":"sha256:"+manifest_digest,"size":len(raw),
         "annotations":{"org.opencontainers.image.ref.name":"engine"}}]}))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("repository");p.add_argument("sha256");p.add_argument("cache",type=Path)
    p.add_argument("--digest-pinned-private-registry",action="store_true",help="Private CA unavailable; require SHA-256 for manifest and every blob; anonymous requests only")
    a=p.parse_args();pull(a.repository,a.sha256,a.cache,a.digest_pinned_private_registry)
