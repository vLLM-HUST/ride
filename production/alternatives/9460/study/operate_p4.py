"""Operate the 9460 Instance Mod mechanism experiment independently of P6."""
import sys
from operate import DEPLOY,HERE,K,call,install

if __name__=="__main__":
    names=("p4.py","p4_traffic.py","p4_accept.py","supervisor.py","shape.py","variant.py","devices.py")
    head,capsule=install({name:HERE/name for name in names})
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",capsule+"/p4.py",*sys.argv[1:]])
