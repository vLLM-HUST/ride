"""Populate only this campaign's fresh model directory and verify against pinned upstream object IDs."""
import hashlib
import json
from pathlib import Path
import os
import subprocess
import sys
manifest=json.loads(Path(sys.argv[1]).read_text())
root=Path(sys.argv[2])
root.mkdir(mode=0o700,parents=True,exist_ok=True)
for f in manifest['files']:
    name=f['rfilename']
    path=root/name
    assert path.parent==root
    def valid(p):
        if not p.is_file() or p.stat().st_size!=f['size']:return False
        h=hashlib.sha256() if f.get('lfs') else hashlib.sha1(f"blob {f['size']}\0".encode())
        with p.open('rb') as stream:
            for chunk in iter(lambda:stream.read(8<<20),b''):h.update(chunk)
        return h.hexdigest()==(f['lfs']['sha256'] if f.get('lfs') else f['blobId'])
    if valid(path):continue
    for url in (f"https://hf-mirror.com/{manifest['repo']}/resolve/{manifest['revision']}/{name}",
                f"https://www.modelscope.cn/models/{manifest['repo']}/resolve/master/{name}"):
        p=path.with_suffix(path.suffix+'.part')
        proc=subprocess.run(['curl','--connect-timeout','8','--speed-time','30','--speed-limit','1024','-fsSL',url,'-o',str(p)])
        if proc.returncode==0 and valid(p):
            os.replace(p,path);print('verified',name,f['size'],flush=True);break
    else:raise RuntimeError('Unverified model file '+name)
