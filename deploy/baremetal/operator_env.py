"""Bootstrap an unprivileged, pinned Ansible operator environment on Ubuntu x86-64."""
import os
from pathlib import Path
import shutil
import subprocess

from baremetal import HERE,read
from prepare_overlay import fetch


def executable(cache,state):
    system=shutil.which("ansible-playbook")
    if system:
        banner=subprocess.check_output([system,"--version"],text=True).splitlines()[0]
        if "[core 2.17.14]" in banner:return system
    wheels=cache/"operator-wheels"
    wheels.mkdir(parents=True,exist_ok=True)
    lock=read(HERE/"operator.lock.json")
    for name,h in lock.items():fetch((name,h,wheels))
    venv=state/"operator-env"
    python=venv/"bin/python"
    subprocess.run(["/usr/bin/python3.10","-m","venv","--without-pip",venv],check=True)
    pip,=wheels.glob("pip-*.whl")
    subprocess.run([python,"-m","pip","install","--no-index","--find-links",wheels,"ansible-core==2.17.14"],
                   check=True,env=dict(os.environ,PYTHONPATH=str(pip)))
    return str(venv/"bin/ansible-playbook")
