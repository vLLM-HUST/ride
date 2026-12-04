"""Allow exact original stock controls to proceed after independently verified unbracketed primary results."""
import sys
from operate import DEPLOY,HERE,K,call,install

if __name__=="__main__":
    names=("formal_unbracketed.py","supervisor.py","shape.py","devices.py","variant.py")
    head,cap=install({name:HERE/name for name in names})
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",cap+"/formal_unbracketed.py",*sys.argv[1:]])
