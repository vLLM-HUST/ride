"""Same Ray 2.60 class-based route and ASGI request with either installed FastAPI pair."""
import argparse
import sys
import importlib.abc
import importlib.machinery
from pathlib import Path
from unittest.mock import patch
from types import SimpleNamespace

p=argparse.ArgumentParser()
p.add_argument("stack",choices=("venv","image"))
args=p.parse_args()
if args.stack=="image":
    root="/usr/local/python3.12.13/lib/python3.12/site-packages"
    class Stack(importlib.abc.MetaPathFinder):
        def find_spec(self,fullname,path,target=None):
            if fullname in ("fastapi","starlette"):
                return importlib.machinery.PathFinder.find_spec(fullname,[root])
    sys.meta_path.insert(0,Stack())
import fastapi,starlette,ray
from fastapi.testclient import TestClient
from ray.serve._private.http_util import make_fastapi_class_based_view
from ray import serve
app=fastapi.FastAPI()
class Model:
    @app.get("/v1/models")
    def models(self):
        return {"model":"qwen"}
make_fastapi_class_based_view(app,Model)
with patch.object(serve,"get_replica_context",return_value=SimpleNamespace(servable_object=Model())):
    response=TestClient(app).get("/v1/models")
print({"stack":args.stack,"ray":ray.__version__,"fastapi":fastapi.__version__,"starlette":starlette.__version__,
       "status":response.status_code,"body":response.text})

# Replicas deserialize an importable endpoint in a fresh Python interpreter.
# The driver-only method signature mutation may not survive a by-reference export.
import os,subprocess,tempfile
from ray import cloudpickle
from ray.serve.api import ensure_serialization_context
ensure_serialization_context()
if len(sys.argv)>2:raise AssertionError("unexpected arguments")
from model_route_diagnostic import Model as RemoteModel
if path:=os.getenv("RIDE_DIAGNOSTIC_ASGI"):
    app=cloudpickle.loads(Path(path).read_bytes())
    with patch.object(serve,"get_replica_context",return_value=SimpleNamespace(servable_object=RemoteModel())):
        r=TestClient(app).get("/v1/models")
    print({"stack":args.stack,"path":"separate-worker","status":r.status_code,"body":r.text})
else:
    app=fastapi.FastAPI()
    app.get("/v1/models")(RemoteModel.models)
    make_fastapi_class_based_view(app,RemoteModel)
    with tempfile.TemporaryDirectory() as folder:
        path=Path(folder)/"asgi.pkl"
        path.write_bytes(cloudpickle.dumps(app))
        subprocess.run([sys.executable,__file__,args.stack],env=dict(os.environ,RIDE_DIAGNOSTIC_ASGI=str(path)),check=True)
