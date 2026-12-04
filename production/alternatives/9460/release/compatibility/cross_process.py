"""Test the upstream Ray Serve class-based-view HTTP path on an isolated CPU cluster."""
import json
import os
from pathlib import Path
import socket
import tempfile
import urllib.request
from urllib.error import HTTPError
from importlib.metadata import version

def main():
    import ray
    from ray import serve
    from cbv_target import Ingress
    with socket.socket() as chooser:
        chooser.bind(("127.0.0.1",0));port=chooser.getsockname()[1]
    with tempfile.TemporaryDirectory(dir="/tmp",prefix="rfa-") as tmp:
        ray.init(address="local",num_cpus=2,include_dashboard=False,_temp_dir=tmp,_node_ip_address="127.0.0.1",
                 runtime_env={"env_vars":{"PYTHONPATH":str(Path(__file__).resolve().parent)}})
        try:
            serve.start(http_options={"host":"127.0.0.1","port":port})
            serve.run(Ingress.bind(),name="compatibility")
            http=urllib.request.build_opener(urllib.request.ProxyHandler({}))
            try:
                with http.open(f"http://127.0.0.1:{port}/v1/models",timeout=20) as response:
                    status=response.status;body=json.load(response)
            except HTTPError as err:status=err.code;body=json.loads(err.read())
            result=dict(versions={k:version(k) for k in ("ray","fastapi","starlette","pydantic")},driver_pid=os.getpid(),
                        http=status,response=body,fresh_replica=status==200 and body.get("pid")!=os.getpid() and bool(body.get("replica")))
            print("RESULT "+json.dumps(result),flush=True)
            if not result["fresh_replica"]:raise RuntimeError("model catalog unavailable in real Serve replica")
        finally:
            serve.shutdown()
            ray.shutdown()

if __name__=="__main__":main()
