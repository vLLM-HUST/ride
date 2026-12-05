"""Deploy the side-channel observer in the owned 9460 head without a Serve application or submission."""
import sys
from operate import DEPLOY,HERE,K,call,install
if __name__=="__main__":
    head,cap=install({"engine_observer.py":HERE/"engine_observer.py"})
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",cap+"/engine_observer.py",*sys.argv[1:]])
