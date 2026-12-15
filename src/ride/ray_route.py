"""Ray 2.60 Serve LLM extension, explicitly opt in for two independent replicas."""
from ray.llm._internal.serve.routing_policies.prefix_aware.prefix_aware_router import PrefixCacheAffinityRouter
from .route_guard import Inflight


class GuardedPrefixRouter(PrefixCacheAffinityRouter):
    def initialize_state(self, imbalanced_threshold=0, **kwargs):
        if imbalanced_threshold != 0:
            raise ValueError('Guard requires native zero-gap fallback')
        self.inflight = Inflight()
        self.accepted = self.overrides = self.checked = 0
        super().initialize_state(imbalanced_threshold=0, **kwargs)

    async def _prefix_match_best_replicas(self, pending_request, candidate_replicas):
        # Ray has already filtered locality and model eligibility. Never expand
        # that candidate set. Let Ray check capacity and handle rejection.
        if (len(candidate_replicas) == 2 and pending_request is not None
                and not pending_request.metadata.multiplexed_model_id
                and self._use_replica_queue_len_cache):
            a, b = candidate_replicas
            qa = self._replica_queue_len_cache.get(a.replica_id)
            qb = self._replica_queue_len_cache.get(b.replica_id)
            self.checked += 1
            chosen = self.inflight.lighter(a.replica_id, b.replica_id, qa, qb)
            if chosen is not None:
                replica = a if chosen == a.replica_id else b
                if qa < replica.max_ongoing_requests:
                    self.overrides += 1
                    return [[replica]]
        return await super()._prefix_match_best_replicas(pending_request, candidate_replicas)

    def on_request_routed(self, pending_request, replica_id, result):
        super().on_request_routed(pending_request, replica_id, result)
        ids = pending_request.kwargs.get('request_token_ids')
        size = len(ids) if isinstance(ids, (list, tuple)) and ids else None
        self.inflight.accept(replica_id, pending_request.metadata.internal_request_id, size)
        self.accepted += 1

    def on_request_completed(self, replica_id, internal_request_id):
        self.inflight.finish(replica_id, internal_request_id)
        super().on_request_completed(replica_id, internal_request_id)

    def on_replica_actor_died(self, replica_id):
        self.inflight.forget(replica_id)
        super().on_replica_actor_died(replica_id)
