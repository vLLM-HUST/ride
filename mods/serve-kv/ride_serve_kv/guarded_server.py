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
        pack = bool(kwargs.get("batch_output_stream") and getattr(request, "stream", False))
        kwargs["batch_output_stream"] = False
        return self._gate.track(lambda: super(LLMServer, self)._run_request(request, **kwargs), pack)

    async def prefix_cache_counters(self, replica_id):
        from prometheus_client import REGISTRY
        current = serve.get_replica_context().replica_id.unique_id
        if replica_id != current:
            raise RuntimeError("Replica binding changed")
        names = {"vllm:prefix_cache_queries_total": "queries", "vllm:prefix_cache_hits_total": "hits"}
        metrics = {}
        for family in REGISTRY.collect():
            for sample in family.samples:
                key = names.get(sample.name)
                if key:
                    metrics[key] = metrics.get(key, 0) + sample.value
        if set(metrics) != {"queries", "hits"}:
            raise RuntimeError("UNSUPPORTED: replica-local vLLM prefix cache counters unavailable")
        return dict(replica_id=current, **metrics)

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
