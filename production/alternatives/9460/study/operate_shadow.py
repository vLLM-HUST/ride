"""Queue or inspect both stock Serve baselines after the primary frozen experiment."""
import sys
from operate import DEPLOY,HERE,K,REPO,call,install
if __name__=="__main__":
    names=("shadow.py","variant.py","proxy_mode.py","shape.py","supervisor.py","devices.py")
    extras={name:HERE/name for name in names}
    extras["native.py"]=REPO/"production/deployment/native.py"
    head,capsule=install(extras)
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",capsule+"/shadow.py",*sys.argv[1:]])
