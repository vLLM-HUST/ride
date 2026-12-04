"""Stream a read-only allowlisted evidence bundle after the campaign, retaining original bytes."""
import argparse
import hashlib
import io
import json
from pathlib import Path
import re
import sys
import tarfile

from bridge import HERE,STUDY,TOOLS,check,current,read,sha


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-run",required=True)
    parser.add_argument("--expected-binding",required=True)
    parser.add_argument("--manifest-sha256",required=True)
    args=parser.parse_args()
    active,_=current(args.expected_run)
    campaign=STUDY/active["run"]
    root=campaign/"study"
    check(sha(root/"binding.json")==args.expected_binding and sha(root/"frozen.json")==args.manifest_sha256,"foreign campaign")
    state=read(campaign/"orchestration/checkpoint.json")
    check(state["phase"] in ("FINISHED","FINISHED_WITH_NEGATIVE_RESULTS","ERROR") and state["study"]["run"]==active["run"],"active qualification; export after stop only")
    sys.path.insert(0,str(TOOLS))
    from export import ALLOWED
    manifest={"private_run":active["run"],"binding":args.expected_binding,"seal":args.manifest_sha256,"phase":state["phase"],"files":{}}
    with tarfile.open(fileobj=sys.stdout.buffer,mode="w|gz",compresslevel=1) as tar:
        for path in sorted(root.rglob("*")):
            relative=path.relative_to(root).as_posix()
            if not any(re.fullmatch(pattern,relative) for pattern in ALLOWED):continue
            check(path.is_file() and not any((root.joinpath(*Path(relative).parts[:i])).is_symlink() for i in range(len(Path(relative).parts)+1)),
                  "unsafe result path")
            metadata=path.stat()
            manifest["files"][relative]={"sha256":sha(path),"bytes":metadata.st_size}
            info=tarfile.TarInfo(relative);info.size=metadata.st_size;info.mode=0o600
            with path.open("rb") as raw:tar.addfile(info,raw)
            after=path.stat()
            check((metadata.st_size,metadata.st_mtime_ns)==(after.st_size,after.st_mtime_ns),"result changed during export")
        raw=json.dumps(manifest,sort_keys=True).encode()
        entry=tarfile.TarInfo("evidence-manifest.json");entry.size=len(raw);entry.mode=0o600
        tar.addfile(entry,io.BytesIO(raw))


if __name__=="__main__":main()
