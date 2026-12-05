"""Start or inspect the one calibration-access process by exact argv after operator reconnect."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from bridge import ARTIFACT,HERE,check,current,private,read


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("action",choices=("start","run"))
    for key in ("run","runtime","binding"):p.add_argument("--expected-"+key,required=True)
    a=p.parse_args();active,_=current(a.expected_run)
    root=private(ARTIFACT/active["run"])
    receipt=read(root/"binding-receipt.json")
    check(receipt["native_owner"]["runtime"]==a.expected_runtime and receipt["binding_sha256"]==a.expected_binding,"different calibration owner")
    common=["--expected-run",a.expected_run,"--expected-runtime",a.expected_runtime,"--expected-binding",a.expected_binding]
    argv=[sys.executable,str(HERE/"calibration_access_owner.py"),"run",*common]
    output=root/"calibration-access-exit.json"
    if a.action=="run":
        result=subprocess.run([sys.executable,"-u",str(HERE/"calibration_access.py"),*common])
        tmp=output.with_suffix(".tmp");tmp.write_text(json.dumps(dict(binding=a.expected_binding,exit_code=result.returncode,owner_pid=os.getpid())))
        os.replace(tmp,output);return
    with (root/"calibration-access-launch.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        if output.is_file():
            print(json.dumps(read(output)));return
        matches=[]
        for proc in Path("/proc").iterdir():
            if not proc.name.isdigit():continue
            try:cmd=(proc/"cmdline").read_bytes().rstrip(b"\0").split(b"\0")
            except OSError:continue
            if cmd==list(map(os.fsencode,argv)):matches.append(int(proc.name))
        check(len(matches)<=1,"multiple matching calibration access owners")
        if not matches:
            with (root/"calibration-access.log").open("ab") as log:
                proc=subprocess.Popen(argv,stdin=subprocess.DEVNULL,stdout=log,stderr=log,start_new_session=True,close_fds=True)
            matches.append(proc.pid)
        print(json.dumps(dict(binding=a.expected_binding,owner_pid=matches[0],exit_code=None)))


if __name__=="__main__":
    os.umask(0o077);main()
