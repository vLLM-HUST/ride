"""Local, isolated Ray Jobs integration. Model is the explicitly labelled CPU fixture."""
import argparse
import hashlib
import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from importlib.metadata import entry_points, version
from pathlib import Path

from ride.sdk import ApiError, PeerClient, RideClient
from developer_accept import exercise, wait


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        return s.getsockname()[1]


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("output",type=Path)
    parser.add_argument("--uninstall-owned-venv", action="store_true")
    args=parser.parse_args()
    output=args.output.resolve()
    output.mkdir(exist_ok=False,parents=True)
    raydir=tempfile.mkdtemp(prefix="rr",dir="/tmp")
    os.environ["PATH"]=str(Path(sys.executable).parent)+os.pathsep+os.environ["PATH"]
    os.environ["RAY_USAGE_STATS_ENABLED"]="0"
    os.environ["NO_PROXY"]="127.0.0.1,localhost"
    def issue(path):
        token=secrets.token_urlsafe(48)
        with os.fdopen(os.open(path, os.O_CREAT|os.O_EXCL|os.O_WRONLY, 0o600), "w") as f:
            f.write(token)
        return token
    dashboard_key=output/"dashboard.token"
    manager_key=output/"manager.token"
    os.environ["RAY_AUTH_MODE"]="token"
    os.environ["RAY_AUTH_TOKEN"]=issue(dashboard_key)
    manager_token=issue(manager_key)
    import ray
    assert ray.__version__=="2.60.0"
    wheel_identity={p:version(p) for p in ("ride-control-plane","ray","ride-readiness-history-mod")}
    point,=entry_points(group="ride.controllers",name="readiness-history")
    print("PACKAGES",wheel_identity,"ADAPTER",point.value,flush=True)
    ctx=ray.init(address="local",num_cpus=1,num_gpus=0,include_dashboard=True,dashboard_port=port(),
                 _node_ip_address="127.0.0.1", _temp_dir=raydir,object_store_memory=90*1024*1024,log_to_driver=False)
    dashboard="http://"+ctx.address_info["webui_url"]
    management="http://127.0.0.1:"+str(port())
    service_port=port()
    name="review-model"
    with (output/"management.log").open("w") as log:
        config={"name":"review","workspace":"review","deployment":"ray","state_file":str(output/"runtime.json"),
                "ray_address":dashboard,"production_writes":True,"management_token_file":str(manager_key)}
        conf=output/"management.json";conf.write_text(json.dumps(config))
        driver=subprocess.Popen([sys.executable,"-m","ride","serve","--listen",management.split("//")[1],
                                 "--config",str(conf)],stdout=log,stderr=log)
        api=RideClient(management,token=manager_token,timeout=60)
        job=None
        try:
            wait(lambda:api.get("/healthz").get("status")=="ok")
            model=dict(id=name,type="mock-vllm",model="mock-vllm",host="127.0.0.1",port=service_port,endpoint="http://127.0.0.1:"+str(service_port),num_cpus=0)
            job=api.models.start(name,model,operation_id="cpu-model",expected_job_id=None)["job_id"]
            wait(lambda:api.models.describe(name)["ready"])
            testargs=argparse.Namespace(management=management,dashboard=dashboard,endpoint="http://127.0.0.1:"+str(port()),
                        output=str(output/"workflow"),id="review-test",model_id="mock-vllm",model_service=name,
                        manager_token_file=str(manager_key), reader_token_file=None,dashboard_token_file=str(dashboard_key),software_fixture=True)
            print("RAW", exercise(testargs),flush=True)
            if args.uninstall_owned_venv:
                prefix=Path(sys.prefix).resolve()
                marker=prefix/".ride-review-owned"
                if (not (prefix/"pyvenv.cfg").is_file() or not marker.is_file()
                        or marker.read_text().strip()!=str(prefix)):
                    raise ValueError("Use only an explicitly designated disposable review venv")
                subprocess.run(["uv","pip","uninstall","--python",sys.executable,"ride-readiness-history-mod"],check=True)
                subprocess.run([sys.executable,"-c","from importlib.metadata import entry_points; "
                                "assert not entry_points(group='ride.controllers',name='readiness-history')"],check=True)
                errors={}
                def inspect(endpoint, read):
                    try:
                        return read()
                    except ApiError as error:
                        errors[endpoint]={"status":error.status,"message":str(error)}
                        return None
                row=inspect("resource",lambda:api.controllers.describe("review-test"))
                system=inspect("status",api.status)
                info=api.models.describe(name)
                generation=PeerClient(info["endpoint"]).post("/v1/chat/completions",
                                 {"model":"mock-vllm","messages":[{"role":"user","content":"Name a planet."}],"max_tokens":16})
                assert info["job_id"]==job and generation["usage"]["completion_tokens"]>0
                after={"entry_points":[],"model_job":info["job_id"],"generation":generation,
                       "errors":errors,"controller":row,"system":system}
                (output/"uninstall.json").write_text(json.dumps(after,indent=2)+"\n")
                assert not errors and row["job_status"]=="STOPPED" and isinstance(system,dict), after
                from uninstall_check import verify
                final = verify(api, output/"workflow")
                (output/"uninstall-readback.json").write_text(json.dumps(final, indent=2)+"\n")
        finally:
            try:
                if job:api.models.stop(name,expected_job_id=job)
            finally:
                driver.terminate()
                driver.wait(timeout=15)
                ray.shutdown()
                dashboard_key.unlink(missing_ok=True)
                manager_key.unlink(missing_ok=True)
    (output/"versions.json").write_text(json.dumps({"packages":wheel_identity,"scope":"local CPU, real Ray Jobs, mock model"},indent=2)+"\n")


if __name__=="__main__":
    main()
