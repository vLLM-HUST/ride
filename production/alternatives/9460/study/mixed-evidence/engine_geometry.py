"""Read only allowlisted fields from an exact replica's worker logs and child process tree."""
import json
from pathlib import Path
import re
import sys

def inspect(pid):
    paths=[Path(f"/proc/{pid}/fd/{i}").readlink() for i in (1,2)]
    source={}
    for p in paths:
        if not re.fullmatch(r"worker-[a-f0-9]+-[a-f0-9]+-"+str(pid)+r"\.(out|err)",p.name):
            raise ValueError("Unexpected replica log: "+p.name)
        all_rows=[]
        for i,line in enumerate(p.open(errors="replace"),1):
            fields={}
            geometry=re.findall(r"""(?:\bblock_size|num_(?:gpu|cpu)_blocks|GPU KV cache size|NPU KV cache size|[\w_]+block_size)[ "'=:]+(?!None)[\d,]+""",line,re.I)
            if geometry:
                fields["geometry"]=geometry
                if "Prefetching checkpoint files into page cache" in line:fields["source"]="checkpoint prefetch bytes, not KV block geometry"
            if geometry or "Initializing a V1 LLM engine" in line:
                fields["engine_pid"]=re.findall(r'pid[= ]+(\d+)',line)
                fields["model"]=re.findall(r'(?:model|served_model_name)=[\'"\[]*([^ ,\]\'"]+)',line)
                all_rows.append(dict(line=i,**fields))
        source[str(p)]=all_rows
    processes={}
    for directory in Path('/proc').iterdir():
        if directory.name.isdigit():
            try:
                s=(directory/'status').read_text()
                processes[int(directory.name)]=(int(re.search(r'^PPid:\s*(\d+)',s,re.M)[1]),re.search(r'^Name:\s*(\S+)',s,re.M)[1])
            except (OSError,TypeError):pass
    descendants={pid};pending=[pid]
    while pending:
        parent=pending.pop()
        for child,(ppid,name) in processes.items():
            if ppid==parent and child not in descendants:descendants.add(child);pending.append(child)
    return dict(replica_pid=pid,worker_id=paths[0].name.split("-")[1],logs=source,
                processes=[dict(pid=i,ppid=processes[i][0],name=processes[i][1]) for i in sorted(descendants) if i in processes])

if __name__=="__main__":print(json.dumps(inspect(int(sys.argv[1])),indent=2))
