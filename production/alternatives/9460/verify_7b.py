"""Verify historical tokenizer/config files and upstream shards as independently sourced inputs."""
import hashlib
import json
from pathlib import Path
import sys

metadata=json.loads(Path(sys.argv[1]).read_text())
weights=json.loads(Path(sys.argv[2]).read_text())
root=Path(sys.argv[3])
expected={Path(e['path']).name:e['sha256'] for e in metadata['files']}
shards={f['rfilename']:f['lfs']['sha256'] for f in weights['files']}
index=json.loads((root/'model.safetensors.index.json').read_text())
if set(index['weight_map'].values())!=set(shards):raise ValueError('Historical index and weight filenames disagree')
for name,h in sorted((expected|shards).items()):
    digest=hashlib.sha256()
    with (root/name).open('rb') as f:
        for chunk in iter(lambda:f.read(8<<20),b''):digest.update(chunk)
    if digest.hexdigest()!=h:raise ValueError('Model input differs: '+name)
    print(name,h,flush=True)
