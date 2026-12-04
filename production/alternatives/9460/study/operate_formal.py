"""Dispatch the frozen 9460 performance window from the authenticated private Ray head."""
import sys
from operate import DEPLOY,HERE,K,call,install


if __name__=="__main__":
    head,target=install({name:HERE/name for name in ("formal.py","formal_job.py","shape.py")})
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",target+"/formal_job.py",*sys.argv[1:]])
