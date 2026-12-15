"""Ray 2.60 request selection over eligible, generation-scoped HTTP bindings.

The owning controller revalidates the selected lease before reserving it.
Lengths are controller observations, never an accelerator utilization claim.
"""

import asyncio
import hashlib
from types import SimpleNamespace
import uuid


class Candidate:
    node_id = availability_zone = None
    multiplexed_model_ids = ()

    def __init__(self, deployment, name, uid, load, capacity):
        from ray.serve._private.common import ReplicaID

        self.name = name
        self.replica_id = ReplicaID(
            hashlib.sha256(uid.encode()).hexdigest(), deployment
        )
        self.load = load
        self.max_ongoing_requests = capacity

    async def get_queue_len(self, deadline_s):
        return self.load


class ServiceRouter:
    def __init__(self, policy, generation):
        if policy not in ("p2c", "prefix-affinity"):
            raise ValueError("Expected a native Ray policy")
        self.policy = policy
        self.generation = generation
        self.router = self.tree = None
        self.lock = asyncio.Lock()

    def start(self):
        import ray
        from ray.serve._private.common import DeploymentID, DeploymentHandleSource
        from ray.serve._private.request_router.pow_2_router import (
            PowerOfTwoChoicesRequestRouter,
        )

        if ray.__version__ != "2.60.0":
            raise RuntimeError("Unsupported Ray release")
        self.deployment = DeploymentID("GenNovaService", self.generation)
        args = dict(
            deployment_id=self.deployment, handle_source=DeploymentHandleSource.REPLICA
        )
        if self.policy == "p2c":
            self.router = PowerOfTwoChoicesRequestRouter(**args)
        else:
            from ray.llm._internal.serve.routing_policies.prefix_aware.prefix_aware_router import (
                PrefixCacheAffinityRouter,
                PrefixTreeActor,
            )

            if not ray.is_initialized():
                raise RuntimeError("Prefix affinity requires an attached Ray runtime")
            router = PrefixCacheAffinityRouter(**args)
            self.tree = PrefixTreeActor.options(num_cpus=0).remote()
            router.initialize_state(
                tree_actor=self.tree, imbalanced_threshold=0, do_eviction=True
            )
            self.router = router

    async def choose(self, rows, payload):
        from ray.serve._private.common import RequestMetadata
        from ray.serve._private.request_router.common import PendingRequest

        async with self.lock:
            if not self.router:
                self.start()
            candidates = [Candidate(self.deployment, *row) for row in rows]
            router = self.router
            router.update_replicas(candidates)
            prompt = payload.get("messages") or payload.get("prompt")
            if isinstance(prompt, list) and all(type(t) is int for t in prompt):
                # Token boundaries must survive normalization (12,3 != 1,23).
                prompt = "".join(f"{t}," for t in prompt)
            uid = uuid.uuid4().hex
            request = PendingRequest(
                [SimpleNamespace(prompt=prompt)], {}, RequestMetadata(uid, uid)
            )
            if self.tree and not router._extract_text_from_request(request):
                raise ValueError("Unsupported prefix input")
            groups = await router.choose_replicas(candidates, request)
            for group in groups:
                chosen = await router._select_from_candidate_replicas(group, 0)
                if chosen is not None:
                    return chosen.name, request, chosen.replica_id
            raise RuntimeError("No eligible candidate")

    def assigned(self, selection):
        if self.tree:
            self.router.on_request_routed(selection[1], selection[2], None)

    def close(self):
        if self.tree:
            import ray

            ray.kill(self.tree, no_restart=True)
            self.tree = None
        self.router = None
