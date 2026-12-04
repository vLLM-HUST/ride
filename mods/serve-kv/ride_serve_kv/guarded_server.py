"""Opt-in Ray 2.60 LLMConfig.server_cls for an isolated KV maintenance target."""
import hmac
import os

from ray import serve
from ray.llm._internal.serve.core.server.llm_server import LLMServer as RayLLMServer
from ride.server import management_credential

from .quiescence import GenerationGate


class LLMServer(RayLLMServer):
    async def __init__(self, llm_config, **kwargs):
        if os.environ.get("RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING") != "0":
            raise ValueError("Guarded KV target requires regular OpenAI ingress")
        self._gate = GenerationGate()
        self._reset_credential = management_credential({
            "production_writes":True, "management_token_file":os.environ["RIDE_KV_RESET_TOKEN_FILE"]})
        await super().__init__(llm_config, **kwargs)

    async def __serve_build_asgi_app__(self):
        raise RuntimeError("Direct engine HTTP bypasses KV maintenance exclusion")

    async def _run_request(self, request, **kwargs):
        async def tracked():
            async with self._gate.generation():
                stream = await super(LLMServer,self)._run_request(request, **kwargs)
                try:
                    async for item in stream:
                        yield item
                finally:
                    await stream.aclose()
        return tracked()

    async def reset_prefix_cache(self):
        raise PermissionError("Use the authenticated idle-replica operation")

    async def reset_idle_prefix_cache(self, credential, replica_id):
        if not isinstance(credential,str) or not hmac.compare_digest(
                b"Bearer "+credential.encode(), self._reset_credential):
            raise PermissionError("KV credential rejected")
        current = serve.get_replica_context().replica_id.unique_id
        if current != replica_id or self.engine is None:
            raise RuntimeError("Engine or replica binding changed")
        async with self._gate.reset():
            await super().reset_prefix_cache()
            return {"replica":current, "active_generations":self._gate.active}
