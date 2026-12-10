"""Opt-in Ray 2.60 LLMConfig.server_cls for an isolated KV maintenance target."""
from contextlib import aclosing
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

    def _verify_target(self, credential, replica_id):
        if not isinstance(credential,str) or not hmac.compare_digest(
                b"Bearer "+credential.encode(), self._reset_credential):
            raise PermissionError("KV credential rejected")
        current = serve.get_replica_context().replica_id.unique_id
        if current != replica_id or self.engine is None:
            raise RuntimeError("Engine or replica binding changed")
        return current

    async def warm_idle_prefix(self, credential, replica_id, tokens, request_id):
        from vllm.entrypoints.openai.completion.protocol import CompletionRequest

        current = self._verify_target(credential, replica_id)
        if not isinstance(tokens, list) or not 1 <= len(tokens) <= 16384 or any(
            type(token) is not int or token < 0 for token in tokens
        ):
            raise ValueError("Warmup requires 1–16384 nonnegative token IDs")
        request = CompletionRequest(
            model=self._llm_config.model_loading_config.model_id, prompt=tokens,
            max_tokens=1, stream=False, temperature=0, request_id=request_id,
        )
        async with self._gate.reset():
            try:
                stream = await super()._run_request(request, engine_method="completions")
                async with aclosing(stream):
                    responses = [item async for item in stream]
                if len(responses) != 1:
                    raise RuntimeError("Unexpected bounded warmup response count")
                response = responses[0]
                usage = getattr(response, "usage", None)
                if usage is None or usage.prompt_tokens != len(tokens) or usage.completion_tokens != 1:
                    raise RuntimeError("Engine did not confirm the warmup generation")
            except BaseException:
                self._gate.uncertain_engine_state = True
                raise
        return {"replica": current, "request_id": request_id, "response_id": response.id,
                "usage": usage.model_dump(), "active_generations": self._gate.active}

    async def reset_idle_prefix_cache(self, credential, replica_id):
        current = self._verify_target(credential, replica_id)
        async with self._gate.reset():
            await super().reset_prefix_cache()
            return {"replica":current, "active_generations":self._gate.active}
