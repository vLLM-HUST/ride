"""Start or reattach the exact one-shot standalone observer independently of the operator SSH session."""
import json
import os
from operate import DEPLOY,HERE,K,call,install
from publish_graph7 import GEN,LOCK,OUT,RUNTIME

REMOTE="""
import json,os,subprocess,sys
from pathlib import Path
script=Path(sys.argv[1]);sys.path.insert(0,str(script.parent))
from bridge import ARTIFACT,VARIANT,check,current,private
active,_=current(sys.argv[2]);home=private(ARTIFACT/active['run'])
if (home/'stock-controls/completed.json').is_file():
 print(json.dumps(dict(complete=True,variant=VARIANT)));sys.exit(0)
argv=[sys.executable,str(script),'--expected-run',sys.argv[2],'--expected-runtime',sys.argv[3]]
def same(p):
 try:return (p/'cmdline').read_bytes().rstrip(b'\\0').split(b'\\0')==[os.fsencode(x) for x in argv]
 except (OSError,ValueError):return False
matching=[p for p in Path('/proc').iterdir() if p.name.isdigit() and same(p)]
check(len(matching)<=1,'multiple observers found')
if matching:pid=int(matching[0].name)
else:
 with (home/'engine-observer-process.log').open('ab') as f:
  child=subprocess.Popen(argv,stdin=subprocess.DEVNULL,stdout=f,stderr=f,start_new_session=True,close_fds=True)
  pid=child.pid
check(same(Path('/proc')/str(pid)),'observer exited before PID/argv readback')
print(json.dumps(dict(pid=pid,source=script.parent.name,run=active['run'],runtime=sys.argv[3],variant=VARIANT,existing=bool(matching))))
"""

if __name__=="__main__":
    if (OUT/"USER_STOP.json").exists():raise SystemExit("This campaign was stopped by its owner.")
    os.environ.update(RIDE_P6_CANDIDATE_LOCK=str(LOCK),RIDE_P6_ENGINE_PROFILE=str(HERE/"ascend-decode-graph7.json"))
    head,cap=install({"engine_observer.py":HERE/"engine_observer.py"})
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python","-c",REMOTE,cap+"/engine_observer.py",GEN,RUNTIME])
