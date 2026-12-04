from pathlib import Path
import re,json,os
files=Path('/tmp/r9460-ac4617c8/ray/session_latest/logs').glob('worker-*.err')
rows=[]; seen=set()
for p in files:
 if not p.is_file() or p.stat().st_ino in seen or p.stat().st_size>15000000:continue
 seen.add(p.stat().st_ino)
 lines=p.read_bytes().decode(errors='replace').splitlines()
 init=[(i,l) for i,l in enumerate(lines,1) if 'Initializing a V1 LLM engine' in l and 'Qwen2.5-0.5B' in l]
 if not init:continue
 evidence={'log':p.name,'model':'Qwen2.5-0.5B','inits':[],'graph_capture_lines':[]}
 for i,l in init:
  evidence['inits'].append({'line':i,'enforce_eager':(re.findall(r'enforce_eager=(True|False)',l) or [None])[0],'mode':(re.findall(r"'cudagraph_mode': *<CUDAGraphMode\.([A-Z_]+)",l) or [None])[0]})
 for i,l in enumerate(lines,1):
  if 'Graph capturing finished in' in l or 'Capturing CUDA graphs' in l:
   evidence['graph_capture_lines'].append(i)
 rows.append(evidence)
print(json.dumps({'worker_logs_scanned':len(seen),'workers_matching':rows}))
