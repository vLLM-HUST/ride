"""Create a per-platform pip lock from a resolved directory of approved wheels."""
import argparse
import email
import hashlib
from pathlib import Path
import re
import zipfile


def freeze(directory):
    pins = {}
    for wheel in sorted(directory.glob("*.whl")):
        with zipfile.ZipFile(wheel) as archive:
            member, = [n for n in archive.namelist() if n.endswith(".dist-info/METADATA")]
            meta = email.message_from_bytes(archive.read(member))
        name = re.sub("[-_.]+","-",meta["Name"]).lower()
        if name in pins: raise ValueError("Ambiguous distribution: "+name)
        sha=hashlib.sha256()
        with wheel.open("rb") as stream:
            for chunk in iter(lambda:stream.read(1024*1024), b""): sha.update(chunk)
        pins[name]=f"{name}=={meta['Version']} --hash=sha256:{sha.hexdigest()}"
    missing = {"ride-control-plane","ray","vllm","torch","huggingface-hub"} - pins.keys()
    if missing: raise ValueError("Missing wheels: "+", ".join(sorted(missing)))
    if not pins["ray"].startswith("ray==2.60.0 "): raise ValueError("Expected qualified Ray 2.60.0 wheel")
    return "\n".join(v for _,v in sorted(pins.items()))+"\n"


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheelhouse",type=Path)
    print(freeze(parser.parse_args().wheelhouse),end="")
