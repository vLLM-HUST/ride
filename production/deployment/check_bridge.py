"""Submit only frozen qualification programs on the dedicated inner Ray head."""
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import sys

TOOLS={"generation_export":"production/deployment/generation_export.py","retire_addon":"production/deployment/retire_addon.py","cancel_probe":"production/serving/cancel_probe.py","export":"production/serving/export.py","capacity_arm":"production/serving/capacity_arm.py","binding":"production/serving/binding.py","audit":"production/serving/audit.py","access_records":"production/serving/access_records.py","fixture":"production/serving/fixture.py","mixed":"production/serving/mixed.py",
       "measure":"production/serving/measure.py","developer":"production/review/developer_accept.py",
       "inspect":"production/operations/inspect_runtime.py"}


def reconcile_checks(scope, profile, jobs, application, write):
    for request in sorted((scope/"checks").glob("*.request")):
        op=request.stem
        result=scope/"checks"/(op+".json")
        if result.exists():continue
        data=json.loads(request.read_text())
        if not re.fullmatch("[a-z0-9][a-z0-9-]{0,48}",op) or set(data)!={"tool","argv"}:
            raise ValueError("Invalid qualification intent")
        tool=data["tool"]
        argv=data["argv"]
        if tool not in TOOLS or not isinstance(argv,list) or not all(isinstance(a,str) for a in argv):
            raise ValueError("Invalid qualification request")
        rel=TOOLS[tool]
        if rel not in profile["check_files"]:
            write(result,dict(status="FAILED",error="Tool absent from this frozen capsule"));continue
        path=scope/"qualification"/rel
        if hashlib.sha256(path.read_bytes()).hexdigest()!=profile["check_files"][rel]:
            write(result,dict(status="FAILED",error="Qualification tool digest mismatch"));continue
        # The operator selects a checked-in program and argv; no shell command is accepted.
        working=scope/"results"
        inner="ride-check-"+scope.name+"-"+op
        script="import os,runpy,sys;os.chdir("+repr(str(working))+");sys.path.insert(0,"+repr(str(path.parent))+");sys.argv="+repr([str(path),*argv])+";runpy.run_path("+repr(str(path))+",run_name='__main__')"
        cmd=shlex.join([sys.executable,"-u","-c",script])
        marker=scope/"checks"/(op+".intent")
        seen=next((j for j in jobs.list_jobs() if j.submission_id==inner),None)
        if seen is None:
            if marker.exists():
                # A timeout after POST is ambiguous. Do not resubmit actions.
                continue
            write(marker,{"job":inner,"request_sha256":hashlib.sha256(request.read_bytes()).hexdigest()})
            env=dict(RIDE_RUN_DIR=str(scope),RIDE_CAMPAIGN_DIR=str(scope.parent/profile["campaign"]), RIDE_MANAGEMENT_URL="http://127.0.0.1:"+str(profile["management_port"]),
                     RIDE_MANAGEMENT_TOKEN_FILE=str(scope/"management.token"),RIDE_DASHBOARD_URL="http://127.0.0.1:"+str(profile["dashboard_port"]),
                     RIDE_MODEL_URL="http://127.0.0.1:"+str(profile["http_port"])+"/"+profile["application"],
                     RIDE_APPLICATION=application,RIDE_SHAPE=profile["shape"])
            if profile["shape"]=="mixed":
                env["RIDE_KV_RESET_TOKEN_FILE"]=str(scope/"kv-writer.token")
            try:
                jobs.submit_job(submission_id=inner,entrypoint=cmd,entrypoint_num_cpus=0,
                                entrypoint_resources={"node:__internal_head__":0.001},runtime_env={"env_vars":env})
            except Exception as e:
                write(scope/"checks"/(op+".uncertain"),dict(job=inner,error=type(e).__name__))
            continue
        if seen.entrypoint!=cmd:raise ValueError("Inner qualification Job identity differs")
        if seen.status.is_terminal():
            row=dict(job=inner,status=seen.status.value,source=rel,source_sha256=profile["check_files"][rel])
            if tool in ("export","generation_export") and seen.status.value=="SUCCEEDED":
                lines=[line[12:] for line in jobs.get_job_logs(inner).splitlines() if line.startswith("RIDE_EXPORT ")]
                if len(lines)!=1 or len(lines[0].encode())>2*1024*1024:
                    raise ValueError("Export requires a single bounded, allowlisted evidence page")
                row["export"]=json.loads(lines[0])
            write(result,row)
