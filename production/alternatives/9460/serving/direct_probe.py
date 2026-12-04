"""Isolate LLMServer model generation from FastAPI parameter binding during diagnosis."""
import os
from pathlib import Path
os.environ.update(RAY_AUTH_MODE="token",RAY_ADDRESS="10.244.2.26:18379",
                  RAY_AUTH_TOKEN=Path("/workspace/home/ride-production-260/management/ray.token").read_text().strip())
import sys
sys.path.insert(0,"/workspace/home/ride-production-260/source")
from ray_serve_compat023 import install
install()
import ray
from ray import serve
from ray.llm._internal.serve.core.configs.openai_api_models import ChatCompletionRequest
from serve_qwen import APP,MODEL,event,dashboard

ray.init(address=os.environ["RAY_ADDRESS"],namespace=APP)
names=[n for n in dashboard()["applications"][APP]["deployments"] if n.startswith("LLMServer:")]
name,=names
handle=serve.get_deployment_handle(name,app_name=APP).options(stream=True)
data=ChatCompletionRequest(model=MODEL,messages=[dict(role="user",content="What is the capital of France?")],max_tokens=20,temperature=0)
for result in handle.chat.remote(data):
    if not getattr(result,"choices",None):
        raise ValueError("model generation failed: "+repr(result))
    event("DIRECT_GENERATION",dict(model=MODEL,deployment=name,response=result.choices[0].message.content,
                                   usage=result.usage.model_dump()))
