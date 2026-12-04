"""Submit, inspect or release the 9460 qualification supervisor in the authorized workspace."""
import os
import sys
from operate import DEPLOY,HERE,K,REPO,call,install

if __name__=="__main__":
    source={name:HERE/name for name in ("supervisor.py","formal.py","shape.py","devices.py","proxy_mode.py","shadow.py","variant.py","late_geometry.py")}
    if os.environ.get("RIDE_P6_ENGINE_PROFILE"):
        source.update({name:HERE/name for name in ("graph_probe.py","graph_evidence.py")})
    source["native.py"]=REPO/"production/deployment/native.py"
    source.update({name:HERE.parent/"serving"/name for name in ("serve_qwen.py","job.py")})
    head,target=install(source)
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",target+"/variant.py",*sys.argv[1:]])
