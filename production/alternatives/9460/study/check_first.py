"""Run independent read-only evidence review on the authorized four-node campaign head."""
import sys
from operate import DEPLOY,HERE,K,call,install

if __name__=="__main__":
    head,target=install({"first_window.py":HERE/"first_window.py"})
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",target+"/first_window.py",*sys.argv[1:]])
