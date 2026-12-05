"""Publish the locked two-model service after its named owner hands back the graph study."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
from urllib.parse import urlsplit

from lifecycle import HERE,KUBE,artifacts,invoke,keep,read,require,vacancy,verify_live
from workspace_identity import inspect as workspace_identity


AREA=HERE.parent
STUDY=AREA/"recovery/generation3/graph6"
HANDOFF=STUDY/"final-handoff.json"
TARGET=AREA/"control/evidence/recovered-9460/metrics6cross/after-handoff/mixed-target.json"
P2=HERE/"evidence/maintenance6"
FINAL="ride6service"
RUN="ride-9460-private-aaf2ac4617c8"
RUNTIME="28a98815558048fb8d65e739b0646e4d"
MANAGER="ride-9460-control-b3ab05dfa5116718afb9"
SEAL="72f009123a3b0de3e4ca71c282d6d0f6e4d5ccd21477d2024ef344702791e405"
TERMINAL={"STOPPED","SUCCEEDED","FAILED"}


def sha(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda:f.read(1024*1024),b""):h.update(chunk)
    return h.hexdigest()


def handoff(path, accepted, frozen, earlier, runtime, *, expected_runtime=RUNTIME, expected_manager=MANAGER, expected_seal=SEAL):
    require(re.fullmatch("[0-9a-f]{64}",accepted) and path.is_file() and not path.is_symlink() and sha(path)==accepted,
            "explicitly accepted handoff SHA-256 differs")
    row=read(path)
    require((row["schema"],row["generation"],row["runtime"],row["management_job"],row["seal"])==
            ("ride.9460.graph-handoff/v1",RUN,expected_runtime,expected_manager,expected_seal),"different handoff owner or study")
    require(sha(frozen)==expected_seal and (runtime["runtime"],runtime["management_job"],runtime["private_run"])==
            (expected_runtime,expected_manager,RUN),"different frozen workload or manager")
    require(row["evidence"],"raw handoff evidence required")
    for name,digest in row["evidence"].items():
        rel=Path(name); src=path.parent/rel
        require(name and not rel.is_absolute() and ".." not in rel.parts and src.resolve()==path.parent.resolve()/rel and
                src!=path and sha(src)==digest,"invalid or changed handoff evidence")
    require("post-campaign-state.json" in row["evidence"],"missing independent handoff readback")
    independent=read(path.parent/"post-campaign-state.json")
    for field in ("generation","runtime","management_job","seal","primary","stock","available_npu","applications",
                  "active_mod_jobs","active_model_jobs","submitted_jobs","devices"):
        require(independent[field]==row[field],"handoff mismatches original field "+field)
    for key,expected in (("primary",324),("stock",162)):
        arm=row[key]
        require(arm["status"] in TERMINAL and re.fullmatch("[a-z0-9-]{5,200}",arm["job"]) and
                type(arm["completed"]) is int and 0<=arm["completed"]<=expected and arm["gate"],"invalid campaign terminal state")
        if arm["status"]!="SUCCEEDED":require(arm["gate"]!="PASS","unsuccessful producer cannot report a successful gate")
        if arm["completed"]<expected:
            require((arm.get("blocking_reason") or row.get("blocking_reason")) and str(arm["gate"]).upper()!="PASS",
                    "incomplete campaign requires a recorded blocker and non-passing gate")
    require(row["primary"]["job"]!=row["stock"]["job"] and row["available_npu"]==4 and row["applications"]=={} and
            row["active_mod_jobs"]==row["active_model_jobs"]==[] and row["submitted_jobs"]==[expected_manager],"experiment retains resources")
    slots={(d["host"],d["pci"],d["pod_uid"]) for d in earlier["devices"]}
    require(len(row["devices"])==len(slots)==4 and all(r["processes"]==[] for r in row["devices"]) and
            {(r["host"],r["pci"],r["uid"]) for r in row["devices"]}==slots,"different or occupied physical devices")
    return row


def api_jobs(ordered,work):
    head,=[k for k,v in work["pods"].items() if v["kind"]=="head"]
    script="""import sys,json,requests
from pathlib import Path
base=Path('/workspace/home/ride-production-260');a=json.loads((base/'active.json').read_bytes())
if a['run']!=sys.argv[1] or a['dashboard']!='http://127.0.0.1:18675':raise ValueError('wrong cluster')
s=requests.Session();s.trust_env=False;s.headers['Authorization']='Bearer '+Path(a['token_file']).read_text().strip()
r=s.get(a['dashboard']+'/api/jobs/',timeout=8);r.raise_for_status()
jobs={j['submission_id']:j['status'] for j in r.json() if j.get('submission_id')}
r=s.get(a['dashboard']+'/api/serve/applications/',timeout=8);r.raise_for_status()
print(json.dumps(dict(bound={k:jobs[k] for k in sys.argv[2:]},active=sorted(k for k,v in jobs.items() if v in ('PENDING','RUNNING')),
                       apps=sorted(r.json()['applications']))))
"""
    out=invoke(KUBE+["exec",head,"-c","ray-head","--","python","-c",script,RUN,*ordered])
    return json.loads(out.stdout)


def json_cli(script,*args):
    return json.loads(subprocess.check_output([sys.executable,str(script),*map(str,args)]))


def retire(evidence,h):
    manager=h["management_job"]; runtime=h["runtime"]
    before=workspace_identity(RUN)
    require(before==read(P2/"workspace-after-stop.json"),"workspace changed since qualified maintenance")
    ordered=[h["primary"]["job"],h["stock"]["job"],manager]
    current=api_jobs(ordered,before)
    require(not current["apps"] and current["bound"][ordered[0]]==h["primary"]["status"] and
            current["bound"][ordered[1]]==h["stock"]["status"],"live graph Job readback differs")
    devices=json_cli(AREA/"control/read_devices.py","--expected-run",RUN,"--target",TARGET,"--require-idle")
    if not (evidence/"devices-before.json").exists():keep(evidence/"devices-before.json",devices)
    status=current["bound"][manager]
    if status=="RUNNING":
        require(current["active"]==[manager],"unrelated active Job")
        inv=json_cli(AREA/"audit/check_retirement_inventory.py",RUN,manager,runtime)
        require(not inv["apps"] and all(r["validation"]=="bound-terminal" or
                (r["id"]=="system-observer" and r["validation"]=="observer-specific-precondition") for r in inv["resources"]),
                "unreconciled registration")
        keep(evidence/"graph-manager-inventory.json",inv)
        keep(evidence/"manager-stop-intent.json",dict(generation=RUN,runtime=runtime,manager=manager))
        receipt=json_cli(AREA/"control/operate.py","stop","--expected-run",RUN,"--expected-management-job",manager)
        require(receipt["job"]==manager and receipt["management_status"]=="STOPPED","old manager did not stop")
        keep(evidence/"graph-manager-stop.json",receipt)
    else:
        require(current["active"]==[] and status=="STOPPED" and (evidence/"manager-stop-intent.json").exists(),
                "old manager retired outside the accepted transition")
    keep(evidence/"vacant.json",vacancy(RUN))


def accept_seven(state,evidence):
    """Exercise a complete .7 maintenance, cleanly remove it, then permit a separate service."""
    saved=evidence/"acceptance";saved.mkdir(mode=0o700,exist_ok=True)
    acceptance=state.parent/"ride7accept"
    args=["--expected-run",RUN,"--campaign","ride7accept","--state",str(acceptance)]
    flags=["--artifact-set","v7",*args]
    tool=HERE/"lifecycle.py"
    if not (saved/"checked-client.json").exists():
        subprocess.run([sys.executable,str(tool),"run",*flags],check=True,stdout=sys.stderr)
        live=json_cli(tool,"status",*flags)
        job=read(acceptance/"service.deploy.json")["result"]["job_id"]
        verify_live(live,job,True)
        client=json_cli(HERE/"client.py","--artifact-set","v7",*args)
        require(client["model_job"]==job and client["application"]==live["application"] and
                set(client["responses"])==set(live["models"]),"pre-publication client identity differs")
        keep(saved/"checked-client.json",client)
    subprocess.run([sys.executable,str(tool),"stop",*flags],check=True,stdout=sys.stderr)
    removed=read(acceptance/"service.released.json")["result"]
    require(not removed["applications"] and not removed["submitted_jobs"] and removed["available_npu"]==4,".7 acceptance service still active")
    physical=json_cli(AREA/"control/read_devices.py","--expected-run",RUN,"--target",TARGET,"--require-idle")
    if not (saved/"devices-after.json").exists():keep(saved/"devices-after.json",physical)
    for phase in ("baseline","upgrade","rollback","service"):
        for step in ("manager","mods-off","deploy","live","remove-model","remove-manager","released"):
            filename=phase+"."+step+".json";keep(saved/filename,read(acceptance/filename))
    keep(evidence/"acceptance-complete.json",dict(state=str(acceptance),campaign="ride7accept",run=RUN,
            lock=artifacts("v7")[0],closed_job=read(acceptance/"service.deploy.json")["result"]["job_id"]))


def publish(state,digest,version="v6"):
    current=version=="v7"
    study=STUDY.parent/("graph7" if current else "graph6")
    manager="ride-9460-control-dd35c4587df1fbcb2c0d" if current else MANAGER
    runtime="42266440b61d43beb4ac4055c29e7197" if current else RUNTIME
    seal=read(study/"freeze-receipt.json")["sha256"] if current else SEAL
    campaign="ride7service" if current else FINAL
    lock=artifacts(version)[0]
    if current:require(lock=="1eed8c08298c3f3b64d1604d2a14d6e77b548d83777eb8dbfc47c59b751f95c0","unqualified .7 release artifacts")
    h=handoff(study/"final-handoff.json",digest,study/"frozen.json",read(P2/"devices-after-release.json"),read(study/"runtime.json"),
              expected_runtime=runtime,expected_manager=manager,expected_seal=seal)
    state=state.absolute();state.mkdir(mode=0o700,parents=True,exist_ok=True)
    require(state.resolve()==state and state.stat().st_uid==os.getuid() and not state.stat().st_mode&0o077,"private state directory required")
    evidence=state/"publication"; evidence.mkdir(mode=0o700,exist_ok=True)
    with (evidence/"operator.lock").open("a") as guard:
        fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
        keep(evidence/"owner.json",dict(generation=RUN,runtime=runtime,manager=manager,seal=seal,
             handoff_sha256=digest,release_lock=lock,campaign=campaign))
        if not (evidence/"vacant.json").exists():retire(evidence,h)
        if current and not (evidence/"acceptance-complete.json").exists():accept_seven(state,evidence)
        args=["--expected-run",RUN,"--campaign",campaign,"--state",str(state)]
        release=["--artifact-set",version,*args]
        subprocess.run([sys.executable,str(HERE/"lifecycle.py"),"serve",*release],check=True,stdout=sys.stderr)
        live=json_cli(HERE/"lifecycle.py","status",*release)
        job=read(state/"service.deploy.json")["result"]["job_id"]
        verify_live(live,job,True)
        if not (evidence/"live.json").exists():keep(evidence/"live.json",live)
        if not (evidence/"client.json").exists():
            candidates=[]
            for prior in state.glob("client-*/receipt.json"):
                row=read(prior)
                if (row["campaign"],row["run"],row["wheel_lock"],row["model_job"],row["application"])==(
                    campaign,RUN,lock,job,live["application"]):
                    candidates.append(dict(row,path=str(prior.parent)))
            c=candidates[0] if candidates else json_cli(HERE/"client.py","--artifact-set",version,*args)
            require(c["model_job"]==job and c["application"]==live["application"] and set(c["responses"])==set(live["models"]),"client identity mismatch")
            for m,res in c["responses"].items():
                r=read(Path(c["path"])/(m+".json"))
                require(r["response"]["model"]==m and r["response"]["id"]==res["completion_id"] and res["usage"]==r["response"]["usage"]
                        and res["usage"]["completion_tokens"]>0 and r["response"]["choices"][0]["message"]["content"],"missing external model response")
                keep(evidence/(m+".json"),r)
            keep(evidence/"client.json",c)
        else:require(read(evidence/"client.json")["model_job"]==job,"stale external-client evidence")
        base="http://127.0.0.1:19460"+urlsplit(live["endpoint"]).path+"/v1"
        result=dict(campaign=campaign,release_lock=lock,model_job=job,application=live["application"],
            management_job=read(state/"service.manager.json")["result"]["management_job"],active_mods=live["active_mods"],
            models=sorted(live["models"]),base_url=base,
            coder_forward='coder --global-config "$HOME/.config/coder-9460" port-forward admin/myc-ride-prod-260 --tcp 127.0.0.1:19460:18671',
            status=shlex.join([sys.executable,str(HERE/"lifecycle.py"),"status",*release]),
            stop=shlex.join([sys.executable,str(HERE/"lifecycle.py"),"stop",*release]),
            previous_tested_stop="acceptance/service.released.json" if current else "maintenance6/receipts/service.released.json",contact=read(evidence/"client.json")["responses"])
        keep(evidence/"service.json",result)
        # Share only generated outputs and public operating commands. Management credentials stay in the workspace.
        published=HERE/"evidence"/("longterm7" if current else "longterm6")
        published.mkdir(parents=True,exist_ok=True)
        if current:
            for f in (evidence/"acceptance").glob("*.json"):
                dest=published/"acceptance";dest.mkdir(exist_ok=True);keep(dest/f.name,read(f))
        for name in ("owner.json","client.json","live.json","qwen-0.5b.json","qwen-7b.json","service.json","devices-before.json","vacant.json"):
            keep(published/name,read(evidence/name))
        usage="# 9460 团队模型服务\n\n"
        usage+=f"RIDE 控制面运行在 {RUN}，应用为 `{live['application']}`。两个模型共用一个授权入口。三个策略 Mod 默认关闭。\n\n"
        usage+="已登录 9460 的客户端可用以下命令将工作区端口转到本机。端口转发维持期间，OpenAI 客户端使用下面的 base URL。\n\n"
        usage+="```sh\n"+result["coder_forward"]+"\n```\n\n`"+base+"`\n\n"
        usage+="模型标识为 `qwen-0.5b` 和 `qwen-7b`。真实授权客户端回执保存在同目录的 `client.json`。\n\n"
        usage+="部署负责人在保存本次状态目录的电脑上运行状态检查或定向停止命令。\n\n```sh\n"+result["status"]+"\n"+result["stop"]+"\n```\n"
        doc=published/"USAGE.md"
        if doc.exists():require(doc.read_text()==usage,"another deployment owns the published usage")
        else:
            with doc.open("x") as f:f.write(usage)
        print(json.dumps(result,indent=2))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--accept-handoff-sha256",required=True)
    p.add_argument("--state",type=Path);p.add_argument("--artifact-set",choices=("v6","v7"),default="v6")
    a=p.parse_args();state=a.state or Path.home()/".local/state/ride/releases"/("ride7service" if a.artifact_set=="v7" else FINAL)
    publish(state,a.accept_handoff_sha256,a.artifact_set)
