"""Export a committed, reproducible internal candidate bundle and verify its extracted evidence."""
import argparse
from hashlib import sha256
import io
import json
import lzma
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination",type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    revision = subprocess.check_output(["git","rev-parse","HEAD"],cwd=root,text=True).strip()
    if subprocess.run(["git","diff","--quiet","HEAD"],cwd=root).returncode:
        raise SystemExit("Commit release changes before export")
    args.destination.mkdir(parents=True,exist_ok=True)
    file = args.destination / f"ride-production-candidate-{revision[:12]}.tar.xz"
    data = subprocess.check_output(["git","archive","--format=tar",revision],cwd=root)
    release = Path("production/alternatives/9460/release")
    buffer = io.BytesIO(data)
    with tarfile.open(fileobj=buffer,mode="a") as bundle:
        included = set()
        for lock in ("artifacts.json","artifacts6.json","artifacts7.json"):
            lock_bytes = subprocess.check_output(["git","show",f"{revision}:{release/lock}"],cwd=root)
            for version in json.loads(lock_bytes)["versions"].values():
                for name,expected in version["files"].items():
                    if expected in included:
                        continue
                    raw = subprocess.check_output(["git","show",f"{version['commit']}:{name}"],cwd=root)
                    if sha256(raw).hexdigest()!=expected:
                        raise ValueError(f"Release input does not match its lock: {name}")
                    entry = tarfile.TarInfo(str(release/"locked-objects"/expected))
                    entry.size = len(raw)
                    bundle.addfile(entry,io.BytesIO(raw))
                    included.add(expected)
    packed = lzma.compress(buffer.getvalue(),preset=4)
    with tempfile.TemporaryDirectory() as scratch:
        archive = Path(scratch) / "archive.tar.xz"
        archive.write_bytes(packed)
        checkout = Path(scratch) / "checkout"
        with tarfile.open(archive,"r:xz") as bundle:
            bundle.extractall(checkout,filter="data")
        subprocess.run([sys.executable,"production/verify.py","--offline"],cwd=checkout,check=True)
        for artifact_set in ("legacy","v6","v7"):
            subprocess.run([sys.executable,str(release/"lifecycle.py"),"verify-artifacts",
                            "--artifact-set",artifact_set],cwd=checkout,check=True)
    file.write_bytes(packed)
    checksum = sha256(packed).hexdigest()
    file.with_suffix(file.suffix+".sha256").write_text(f"{checksum}  {file.name}\n")
    print(f"{revision}  {file}  {checksum}")


if __name__=="__main__":
    main()
