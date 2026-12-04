"""Run a scoped P6 lifecycle operation in the private Ray head after pinning its implementations."""
import sys
from operate import DEPLOY,HERE,K,REPO,call,install


def main():
    head,target=install({"proxy_mode.py":HERE/"proxy_mode.py","shape.py":HERE/"shape.py","devices.py":HERE/"devices.py","native.py":REPO/"production/deployment/native.py"})
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",target+"/shape.py",*sys.argv[1:]])


if __name__=="__main__":main()
