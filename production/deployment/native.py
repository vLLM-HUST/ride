"""Native Ray Serve control for single-model ordinary Chat benchmarks."""
import json
from pathlib import Path
import signal
import sys
import threading
import ray
from ray import serve
from ray.serve.llm import build_openai_app

path=Path(sys.argv[1])
config=json.loads(path.read_text())
stop=threading.Event()
for sig in (signal.SIGINT,signal.SIGTERM):
    signal.signal(sig,lambda *_:stop.set())
ray.init(address="auto",namespace=config["id"])
actual=config["id"]+"-"+str(ray.get_runtime_context().get_job_id())
try:
    serve.run(build_openai_app(config["args"]),name=actual,route_prefix="/"+config["id"],
              external_scaler_enabled=config["external_scaler_enabled"])
    stop.wait()
finally:
    if actual in serve.status().applications:serve.delete(actual)
    ray.shutdown()
