"""Run the .7 144-stream functional qualification against the uniquely bound official Request Mod."""
import sys
from operate import DEPLOY,HERE,K,call,install

if __name__=="__main__":
    files={name:HERE/name for name in ("trace144.py","trace144-contract.json","shape.py")}
    head,source=install(files)
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",source+"/trace144.py",*sys.argv[1:]])
