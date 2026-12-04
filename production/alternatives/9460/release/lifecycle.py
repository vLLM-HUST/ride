"""Drive a maintenance-window upgrade, rollback, removal and persistent redeployment on 9460."""
import argparse
from datetime import datetime,timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

HERE=Path(__file__).resolve().parent
REPO=HERE.parents[3]
CONTROL=Path("production/alternatives/9460/control")
sys.path.insert(0,str(HERE.parent/"control"))
from operate import BASE,KUBE,invoke


def require(ok,message):
    if not ok:raise ValueError(message)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def artifacts():
    raw=(HERE/"artifacts.json").read_bytes()
    versions=json.loads(raw)["versions"]
    require(versions["baseline"]["files"][str(CONTROL/"manage.py")]!=versions["candidate"]["files"][str(CONTROL/"manage.py")],
            "upgrade must use different installed management code")
    return digest(raw),versions


def materialize(source,root):
    for name,expected in source["files"].items():
        raw=subprocess.check_output(["git","-C",str(REPO),"show",source["commit"]+":"+name])
        require(digest(raw)==expected,"frozen file changed: "+name)
        path=root/name
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_bytes(raw)


def read(path):
    return json.loads(path.read_bytes())


def keep(path,value):
    if path.exists():
        require(read(path)==value,"receipt collision")
        return
    with tempfile.NamedTemporaryFile(mode="w",dir=path.parent,delete=False) as out:
        json.dump(value,out,indent=2);out.flush();os.fsync(out.fileno())
    try:os.link(out.name,path)
    finally:os.unlink(out.name)


def vacancy(run):
    pods=json.loads(invoke(KUBE+["get","pod","-l","ray.io/cluster=ray-admin-myc-ride-prod-260","-o","json"]).stdout)["items"]
    head,=[p["metadata"]["name"] for p in pods if p["metadata"]["labels"]["ray.io/node-type"]=="head" and p["status"]["phase"]=="Running" and not p["metadata"].get("deletionTimestamp")]
    data=invoke(KUBE+["exec","-i",head,"-c","ray-head","--",BASE+"/venv/bin/python","-",run],(HERE/"vacancy.py").read_bytes())
    return json.loads(data.stdout)


def verify_live(row,job):
    require(row["job"]==job and not row["active_mods"] and row["external_scaler_enabled"] is False
            and row["allocated_npu"]==row["available_npu"]==2 and set(row["models"])=={"qwen-0.5b","qwen-7b"},"wrong deployment readback")
    actors=set()
    for model in row["models"].values():
        actors.add(model["replica"]["actor_id"])
        require({r["stream"] for r in model["responses"]}=={True,False} and
                all(r["id"] and r["text"] and r["usage"]["completion_tokens"]>0 for r in model["responses"]),"missing real generation")
    require(len(actors)==2,"model replicas are not independent")


def steps(action):
    out=[]
    for stage,version in [("baseline","baseline"),("upgrade","candidate"),("rollback","baseline"),("service","candidate")]:
        for phase in ("vacant","manager","defaults","mods-off","preflight","deploy","live"):
            out.append((stage,version,phase))
        if stage!="service" or action=="stop":
            out.extend((stage,version,p) for p in ("remove-model","remove-manager","released"))
    return out


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action",choices=("verify-artifacts","run","status","stop"))
    cli.add_argument("--state",type=Path)
    cli.add_argument("--expected-run")
    cli.add_argument("--campaign")
    args=cli.parse_args()
    lock,versions=artifacts()
    with tempfile.TemporaryDirectory() as tmp:
        roots={name:Path(tmp)/name for name in versions}
        for name,source in versions.items():materialize(source,roots[name])
        if args.action=="verify-artifacts":
            print(json.dumps(dict(lock=lock,commits={v:k["commit"] for v,k in versions.items()})));return
        require(args.state is not None and re.fullmatch(r"ride-9460-private-[a-f0-9]{12}",args.expected_run or "")
                and re.fullmatch(r"[a-z][a-z0-9]{3,12}",args.campaign or ""),"explicit state, generation and campaign required")
        state=args.state.absolute()
        state.mkdir(mode=0o700,parents=True,exist_ok=True)
        require(not state.is_symlink() and state.stat().st_uid==os.getuid() and not state.stat().st_mode&0o077,"private operator state required")
        with (state/"operator.lock").open("a") as guard:
            fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
            keep(state/"owner.json",dict(run=args.expected_run,campaign=args.campaign,lock=lock,
                    runner=digest(Path(__file__).read_bytes()),vacancy=digest((HERE/"vacancy.py").read_bytes())))
            if args.action=="status":
                require((state/"service.live.json").exists() and not (state/"service.remove-model.json").exists(),"no verified live service recorded")
                m=read(state/"service.manager.json")["result"]
                cmd=[sys.executable,str(roots["candidate"]/CONTROL/"operate_dual.py"),"status","--profile","dual",
                     "--expected-runtime",m["runtime"],"--expected-generation",args.expected_run]
                result=json.loads(subprocess.check_output(cmd))
                verify_live(result,read(state/"service.deploy.json")["result"]["job_id"])
                print(json.dumps(result,indent=2));return
            if args.action=="stop":require((state/"service.live.json").exists(),"verified persistent deployment required for targeted stop")
            else:require(not (state/"service.remove-model.json").exists(),"persistent instance already retired")
            for stage,version,phase in steps(args.action):
                record=state/(stage+"."+phase+".json")
                if record.exists():continue
                root=roots[version]/CONTROL
                def receipt(prior):return read(state/(stage+"."+prior+".json"))["result"]
                mg=[sys.executable,str(root/"operate.py")]
                dual=[sys.executable,str(root/"operate_dual.py")]
                gen=["--expected-run",args.expected_run]
                label=args.campaign+"-"+stage
                if phase in ("vacant","released"):
                    command=["vacancy.py",args.expected_run]
                    result=vacancy(args.expected_run)
                else:
                    if phase=="manager":
                        command=mg+["start",*gen,"--release",label]
                    elif phase in ("mods-off","remove-manager"):
                        command=mg+["status" if phase=="mods-off" else "stop",*gen,"--expected-management-job",receipt("manager")["management_job"]]
                    else:
                        manager=receipt("manager")
                        flags=["--expected-generation",args.expected_run,"--expected-runtime",manager["runtime"],"--profile","dual"]
                        calls={"defaults":["retire-observer","--expected-observer",manager["observer_job"]],"preflight":["preflight"],
                               "deploy":["start"],"live":["status"],"remove-model":["stop"]}
                        command=dual+calls[phase]+flags
                    until=time.monotonic()+1200
                    while True:
                        res=subprocess.run(command,capture_output=True,text=True)
                        if res.returncode==0:
                            if phase=="mods-off":
                                roles=json.loads(res.stdout)["registered"]["controllers"]
                                require(len(roles)==1 and roles[0]["job_id"]==receipt("manager")["observer_job"],"unexpected registered Controller")
                                if roles[0]["job_status"]!="STOPPED":
                                    require(time.monotonic()<until,"observer did not reach STOPPED")
                                    time.sleep(1);continue
                            break
                        detail=res.stderr[-3000:]
                        with (state/"errors.jsonl").open("a") as errors:
                            errors.write(json.dumps(dict(utc=datetime.now(timezone.utc).isoformat(),stage=stage,phase=phase,returncode=res.returncode,stderr_sha256=digest(res.stderr.encode()),
                                reason="model Job starting" if "owned model Job not Ready" in detail else "command failed; use authorized scoped source logs"))+"\n")
                        if phase=="live" and "owned model Job not Ready" in detail and time.monotonic()<until:
                            time.sleep(8);continue
                        raise RuntimeError(f"{stage}.{phase} failed; check {state/'errors.jsonl'}")
                    result=json.loads(res.stdout)
                    command=[Path(arg).name if arg.startswith(tmp) else arg for arg in command]
                    if phase=="manager":
                        require(result["private_generation"]==args.expected_run and not result["managed_models"]
                                and result["unauthorized_write"]==403,"management identity or clean state differs")
                    elif phase=="live":verify_live(result,receipt("deploy")["job_id"])
                    elif phase=="remove-model":
                        require(result["stopped_job"]==receipt("deploy")["job_id"] and result["application_absent"]==receipt("live")["application"]
                                and result["available_npu"]==4,"owned application or NPU release differs")
                    elif phase=="remove-manager":
                        require(result["job"]==receipt("manager")["management_job"] and result["management_status"]=="STOPPED","management Job did not stop")
                keep(record,dict(result=result,command=command,git=versions[version]["commit"],utc=datetime.now(timezone.utc).isoformat()))
                print(json.dumps(dict(stage=stage,phase=phase,receipt=str(record))),flush=True)


if __name__=="__main__":main()
