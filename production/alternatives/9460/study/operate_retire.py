"""Stop only an unstarted, explicitly identified P4/P6 candidate."""
import sys
from operate import DEPLOY,HERE,K,call,install
if __name__=="__main__":
    head,capsule=install({name:HERE/name for name in ("retire_candidate.py","shape.py")})
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",capsule+"/retire_candidate.py",*sys.argv[1:]])
