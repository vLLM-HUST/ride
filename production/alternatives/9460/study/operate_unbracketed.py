"""Release a verified unbracketed study on the original 9460 private Dashboard."""
import sys
from operate import DEPLOY,HERE,K,call,install

if __name__=="__main__":
    names=("release_unbracketed.py","variant.py","shape.py","supervisor.py","devices.py")
    head,capsule=install({name:HERE/name for name in names})
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",capsule+"/release_unbracketed.py",*sys.argv[1:]])
