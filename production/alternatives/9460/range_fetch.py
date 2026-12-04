"""Fetch the pinned LFS object in bounded concurrent ranges, then verify the entire SHA-256."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
from pathlib import Path
import sys
import urllib.request
import json
m=json.loads(Path(sys.argv[1]).read_text())
f=next(x for x in m['files'] if x['rfilename']==sys.argv[3])
folder=Path(sys.argv[2]); dest=folder/f['rfilename']
url=f"https://hf-mirror.com/{m['repo']}/resolve/{m['revision']}/{f['rfilename']}"
scratch=dest.with_suffix('.ranged')
size=f['size']
chunk=16*1024*1024
fd=os.open(scratch,os.O_RDWR|os.O_CREAT,0o600)
def part(start):
    end=min(start+chunk,size)-1
    for attempt in range(3):
        try:
            req=urllib.request.Request(url+f'?chunk={start}',headers={'Range':f'bytes={start}-{end}'})
            with urllib.request.urlopen(req,timeout=45) as resp:
                if resp.status!=206 or resp.headers.get('Content-Range')!=f'bytes {start}-{end}/{size}':
                    raise ValueError('Invalid range reply')
                data=resp.read(chunk+1)
            if len(data)!=end-start+1:raise ValueError('Incomplete range')
            if os.pwrite(fd,data,start)!=len(data):raise OSError('Short write')
            return
        except Exception:
            if attempt==2:raise
try:
    os.ftruncate(fd,size)
    with ThreadPoolExecutor(max_workers=8) as pool:list(pool.map(part,range(0,size,chunk)))
    os.fsync(fd)
finally:os.close(fd)
h=hashlib.sha256()
with scratch.open('rb') as b:
    for c in iter(lambda:b.read(8<<20),b''):h.update(c)
if h.hexdigest()!=f['lfs']['sha256']:raise ValueError('Whole model digest mismatch')
os.replace(scratch,dest)
print('verified',f['rfilename'],size,h.hexdigest())
