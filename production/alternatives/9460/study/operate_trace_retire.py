"""Verify and retire the exact .6 study with the unjoinable Request trace."""
import sys
from operate import DEPLOY,HERE,K,call,install

if __name__=="__main__":
    files={name:HERE/name for name in ("trace_identity_retire.py","variant.py","shape.py","supervisor.py","devices.py")}
    head,source=install(files)
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",source+"/trace_identity_retire.py",*sys.argv[1:]])
