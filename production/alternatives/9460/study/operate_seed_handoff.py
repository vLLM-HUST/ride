"""Watch the current formal series and hand over to a seed-aware coordinator at a quiescent boundary."""
import sys
from operate import DEPLOY,HERE,K,REPO,call,install

if __name__=="__main__":
    files={name:HERE/name for name in ("seed_handoff.py","supervisor.py","formal.py","shape.py","devices.py","proxy_mode.py")}
    files["native.py"]=REPO/"production/deployment/native.py"
    head,capsule=install(files)
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",capsule+"/seed_handoff.py",*sys.argv[1:]])
