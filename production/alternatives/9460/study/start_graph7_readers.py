"""Start the .7 read-only Mac evidence readers detached, or report matching readers already running."""
import json
import os
import shlex
import subprocess
import sys
from operate import HERE
from publish_graph7 import GEN,LOCK,OUT,RUNTIME


def main():
    if (OUT/"USER_STOP.json").exists():raise SystemExit("This campaign was stopped by its owner.")
    env=dict(os.environ,RIDE_P6_CANDIDATE_LOCK=str(LOCK),RIDE_P6_ENGINE_PROFILE=str(HERE/"ascend-decode-graph7.json"))
    shared=["--expected-run",GEN,"--expected-runtime",RUNTIME]
    jobs=[("observe_variant","observe",[str(OUT/"observation"),*shared]),
          ("collect_stock","collect-stock",[str(OUT/"stock.tar.gz"),*shared,"--wait-for",str(OUT/"stock-submit.json")]),
          ("observe_graph7_seals","seal-watch",[]),("close_graph7","close",[]),("mirror_engine_timeline","engine-mirror",[])]
    processes=subprocess.check_output(["ps","-ax","-o","pid=,command="],text=True).splitlines()
    launched={}
    for name,label,args in jobs:
        argv=[sys.executable,str(HERE/(name+".py")),*args]
        exact=[]
        for line in processes:
            left=line.strip().split(maxsplit=1)
            if len(left)!=2:continue
            try:cmd=shlex.split(left[1])
            except ValueError:continue
            if cmd[1:]==argv[1:]:exact.append(int(left[0]))
        if len(exact)>1:raise ValueError("multiple exact readers: "+name)
        if exact:
            launched[name]=dict(existing=True,pid=exact[0]);continue
        with (OUT/(label+".log")).open("ab") as log,(OUT/(label+".stderr")).open("ab") as errors:
            p=subprocess.Popen(argv,stdin=subprocess.DEVNULL,stdout=log,stderr=errors,close_fds=True,
                               start_new_session=True,env=env)
        launched[name]=dict(existing=False,pid=p.pid)
    print(json.dumps(launched,indent=2))


if __name__=="__main__":
    os.umask(0o077);main()
