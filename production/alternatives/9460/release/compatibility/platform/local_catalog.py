"""CPU-only cross-process catalog check using the actual Ray 2.60 OpenAiIngress."""
import hashlib
from importlib import metadata
import inspect
import json
import os
from pathlib import Path
import platform
import socket
import sys
import tempfile
import urllib.error
import urllib.request


def main():
    expected = {"ray":"2.60.0","fastapi":"0.133.0","starlette":"1.0.1","vllm":"0.23.0"}
    versions = {}
    for name in [*expected, "pyarrow", "torch"]:
        try:
            versions[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            versions[name] = None
    print(json.dumps(dict(driver=os.getpid(), platform=platform.platform(), versions=versions)), flush=True)
    if any(versions[k] != v for k,v in expected.items()):
        raise RuntimeError("Local package versions do not match the requested catalog qualification")
    compat = Path(__file__).resolve().parents[3] / "runtime/compat"
    sys.path.insert(0,str(compat))
    from ray_serve_compat023 import install
    install()
    import ray
    from ray import serve
    from ray.llm._internal.serve.core.configs.openai_api_models import ModelCard
    from ray.llm._internal.serve.core.ingress.ingress import OpenAiIngress, make_fastapi_ingress
    source = Path(inspect.getfile(OpenAiIngress))
    print(json.dumps(dict(model_class=OpenAiIngress.__qualname__,source=str(source),
                          sha256=hashlib.sha256(source.read_bytes()).hexdigest())),flush=True)

    @serve.deployment
    class CatalogHandle:
        """Provide a real Serve handle for the catalog-only model card."""

        def check_health(self):
            pass

    card = ModelCard(id="catalog-only",object="model",owned_by="acceptance",permission=[],metadata={})
    ingress = serve.deployment(name="CatalogIngress")(make_fastapi_ingress(OpenAiIngress))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        port=sock.getsockname()[1]
    with tempfile.TemporaryDirectory(dir="/tmp",prefix="rp2-") as folder:
        ray.init(address="local",num_cpus=2,num_gpus=0,include_dashboard=False,_temp_dir=folder,_node_ip_address="127.0.0.1",
                 runtime_env={"env_vars":{"PYTHONPATH":str(compat)+os.pathsep+os.environ.get("PYTHONPATH","")},
                              "worker_process_setup_hook":install})
        try:
            serve.start(http_options={"host":"127.0.0.1","port":port})
            serve.run(ingress.bind({card.id:CatalogHandle.bind()},{card.id:card}), name="cpu-catalog")
            http=urllib.request.build_opener(urllib.request.ProxyHandler({}))
            for path in ["/v1/models","/v1/models/catalog-only"]:
                try:
                    with http.open(f"http://127.0.0.1:{port}"+path,timeout=20) as res:
                        status=res.status
                        body=json.load(res)
                except urllib.error.HTTPError as err:
                    status=err.code
                    body=json.loads(err.read())
                print(json.dumps(dict(path=path,status=status,response=body)),flush=True)
                if status!=200:
                    raise RuntimeError("Actual model route returned "+str(status))
                assert ([row["id"] for row in body["data"]]==[card.id]) if path=="/v1/models" else body["id"]==card.id
            owned=[{"name":a["Name"],"pid":a["Pid"],"state":a["State"]} for a in ray._private.state.actors().values()
                   if "cpu-catalog" in a["Name"] and "CatalogIngress" in a["Name"] and a["State"]=="ALIVE"]
            assert len(owned)==1 and owned[0]["pid"] not in (0,os.getpid())
            print(json.dumps(dict(driver=os.getpid(),actual_ingress=owned)),flush=True)
        finally:
            serve.shutdown()
            ray.shutdown()


if __name__=="__main__":
    main()
