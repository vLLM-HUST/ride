"""Process-local compatibility for Ray Serve LLM 2.60 and vLLM 0.23.
No installed package files are modified. Call install in driver and worker hook.
"""
import importlib
import sys
import types

def install():
 import vllm
 if not vllm.__version__.startswith('0.23.'):
  raise RuntimeError('compat023 requires vLLM 0.23; loaded '+vllm.__version__+' from '+vllm.__file__)
 for new,old in [
  ('vllm.entrypoints.serve.engine','vllm.entrypoints.openai.engine'),
  ('vllm.entrypoints.serve.engine.protocol','vllm.entrypoints.openai.engine.protocol'),
  ('vllm.entrypoints.launchers','vllm.entrypoints.openai'),
  ('vllm.entrypoints.launchers.cli_args','vllm.entrypoints.openai.cli_args')]:
  sys.modules.setdefault(new,importlib.import_module(old))
 import vllm.exceptions
 if not hasattr(vllm.exceptions,'VLLMClientError'):
  vllm.exceptions.VLLMClientError=vllm.exceptions.VLLMNotFoundError
 if 'vllm.renderers.online_renderer' not in sys.modules:
  from vllm.entrypoints.serve.render.serving import OpenAIServingRender
  from vllm.entrypoints.openai.models.serving import OpenAIModelRegistry
  from vllm.entrypoints.openai.models.protocol import BaseModelPath
  class OnlineRenderer(OpenAIServingRender):
   def __init__(self,model_config,renderer,**kwargs):
    names=model_config.served_model_name or [model_config.model]
    if isinstance(names,str):names=[names]
    registry=OpenAIModelRegistry(model_config,[BaseModelPath(name=n,model_path=model_config.model) for n in names])
    kwargs.setdefault('reasoning_parser',None)
    super().__init__(model_config,renderer,registry,**kwargs)
  module=types.ModuleType('vllm.renderers.online_renderer')
  module.OnlineRenderer=OnlineRenderer
  sys.modules[module.__name__]=module
 print('COMPAT023_INSTALLED',vllm.__version__,vllm.__file__,flush=True)
