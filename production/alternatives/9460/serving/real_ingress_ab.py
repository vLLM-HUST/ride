"""Fresh-process deserialization and real HTTP dispatch of Ray 2.60's OpenAiIngress."""
import importlib.abc
import importlib.machinery
import inspect
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

mode=sys.argv[1]
if mode=="image":
    class Pair(importlib.abc.MetaPathFinder):
        def find_spec(self,name,path,target=None):
            if name in ("fastapi","starlette"):
                return importlib.machinery.PathFinder.find_spec(name,["/usr/local/python3.12.13/lib/python3.12/site-packages"])
    sys.meta_path.insert(0,Pair())
import logging
logging.getLogger("torch_npu.env").disabled=True
sys.path.insert(0,"/workspace/home/ride-production-260/source")
from ray_serve_compat023 import install
install()
import fastapi,starlette
from fastapi.testclient import TestClient
from ray import cloudpickle,serve
from ray.serve.api import ensure_serialization_context
from ray.llm._internal.serve.core.ingress.ingress import OpenAiIngress,make_fastapi_ingress

ensure_serialization_context()
if path:=os.environ.get("RIDE_REAL_ASGI_DIAGNOSTIC"):
    app=cloudpickle.loads(Path(path).read_bytes())
    actor=object.__new__(OpenAiIngress)
    actor._model_cards={}
    actor._lora_paths={}
    actor._default_serve_handles={}
    with patch.object(serve,"get_replica_context",return_value=SimpleNamespace(servable_object=actor)):
        response=TestClient(app,raise_server_exceptions=False).get("/v1/models")
    print("REAL_ROUTE",{"fastapi":fastapi.__version__,"starlette":starlette.__version__,"status":response.status_code,"body":response.text},flush=True)
else:
    cls=make_fastapi_ingress(OpenAiIngress)
    app=inspect.getclosurevars(cls.__init__).nonlocals["frozen_app_or_func"]
    with tempfile.TemporaryDirectory() as folder:
        path=Path(folder)/"ingress.pkl"
        path.write_bytes(cloudpickle.dumps(app))
        subprocess.run([sys.executable,__file__,mode],env=dict(os.environ,RIDE_REAL_ASGI_DIAGNOSTIC=str(path)),check=True)
