"""Ray 2.60 native selection for externally registered GenNova workers.

The external provider owns transport and generation discovery. Ray owns ranking,
Dynamo reservations and block indexing. Only the provider's event loop calls this.
"""

import asyncio
from dataclasses import dataclass
import time
from types import SimpleNamespace

import msgpack
import ray
import zmq.asyncio
from ray.serve._private.common import (
    DeploymentID,
    DeploymentHandleSource,
    ReplicaID,
    RequestMetadata,
)
from ray.serve._private.request_router.common import PendingRequest
from ray.llm._internal.serve.routing_policies.kv_aware.kv_aware_router import (
    KVAwareRouter,
)
from ray.llm._internal.serve.routing_policies.kv_aware.kv_token_tracker import (
    KVTokenTracker,
    get_worker_id,
)
from .kv_events import BLOCK, Mirror


class ExternalTracker(KVTokenTracker):
    def _start_replica_tracking(self):
        # LongPoll would discover only GenNovaIngress, not its HTTP pool.
        # The provider explicitly registers each live generation below.
        pass


@dataclass
class Target:
    replica_id: ReplicaID
    name: str
    epoch: str
    socket: object
    mirror: Mirror
    sequence: int = 0

    @property
    def uid(self):
        return get_worker_id(self.replica_id.unique_id)

    async def update(self, feed):
        if feed["epoch"] != self.epoch:
            raise ValueError("changed engine")
        events = self.mirror.apply(feed["version"], feed["reset"], feed["changes"])
        if events:
            await self.socket.send_multipart(
                [
                    b"kv",
                    self.sequence.to_bytes(8, "big"),
                    msgpack.packb([time.time(), events, 0]),
                ]
            )
            self.sequence += 1


class Native:
    def __init__(self, generation):
        if ray.__version__ != "2.60.0":
            raise RuntimeError("Requires Ray 2.60.0")
        self.deployment = DeploymentID("GenNovaIngress", generation)
        self.tracker = ExternalTracker(
            indexer_threads=1,
            serve_deployment_id=self.deployment,
            ingress_replica_rank=0,
        )
        if self.tracker._svc is None:
            raise RuntimeError("Missing Dynamo SelectionService")
        self.router = KVAwareRouter(self.deployment, DeploymentHandleSource.REPLICA)
        # Do not install a process-global tracker or allow random tracker-less selection.
        self.router._kv_token_tracker = self.tracker
        self.targets = {}

    async def add(self, name, instance, epoch, capacity):
        sock = zmq.asyncio.Context.instance().socket(zmq.XPUB)
        sock.linger = 0
        try:
            addr = "tcp://127.0.0.1:" + str(sock.bind_to_random_port("tcp://127.0.0.1"))
            uid = msgpack.packb([self.deployment.app_name, name, instance, epoch]).hex()
            t = Target(ReplicaID(uid, self.deployment), name, epoch, sock, Mirror())
            if any(t.uid == w.uid for w in self.targets.values()):
                raise ValueError("duplicate target")
            self.tracker._register_block_size(BLOCK, uid)
            await self.tracker._upsert_worker(
                t.uid,
                uid,
                dict(dp_rank=0, endpoint=addr, max_num_batched_tokens=capacity),
            )
            # Wait for the actual SUB. A bind alone can lose initial events.
            if not (await sock.recv()).startswith(b"\x01"):
                raise RuntimeError("no subscription")
            self.targets[name] = t
        except BaseException:
            sock.close()
            raise

    def loads(self):
        return self.tracker._svc.loads()

    async def select(self, names, ids, limit, key, observed):
        if not ids or not names or self.router._kv_token_tracker is not self.tracker:
            raise ValueError("invalid native selection")
        targets = [self.targets[n] for n in names]
        # A lost ZMQ message must not silently change a choice. Compare the
        # native overlap to the recoverable chain before allowing dispatch.
        # The engine's exact endpoint lookup is the verifier. Do not scan
        # token prefixes a second time here or credit a partial checkpoint.
        want = {t.uid: observed[t.name] for t in targets}
        if any(
            type(n) is not int or not 0 <= n < len(ids) or n % BLOCK
            for n in want.values()
        ):
            raise ValueError("unsupported prefix boundary")
        for _ in range(12):
            scores = await self.tracker._svc.overlap_scores(
                dict(model_name="default", tenant_id="default", token_ids=ids)
            )
            got = {w["worker_id"]: w["host_pinned_blocks"] for w in scores["workers"]}
            if all(got.get(k) == v // BLOCK for k, v in want.items()):
                break
            await asyncio.sleep(0.005)
        else:
            raise ValueError("index out of sync")
        req = PendingRequest(
            [SimpleNamespace(max_tokens=limit)],
            dict(request_token_ids=ids),
            RequestMetadata(key, key),
        )
        (group,) = await self.router.choose_replicas(targets, req)
        (target,) = group
        if self.tracker._requests[key].worker_id != target.uid:
            raise RuntimeError("reservation mismatch")
        return target, {w.name: got[w.uid] * BLOCK for w in targets}

    async def progress(self, key, count):
        if count > 0 and key in self.tracker._requests:
            state = self.tracker._requests[key]
            if not state.prefill_completed:
                await self.tracker.on_prefill_complete(key)
            if count > state.output_tokens:
                await self.tracker.on_decode_progress(key, count)

    async def finish(self, key):
        await self.tracker.on_request_completed(key)

    async def close(self):
        try:
            await self.tracker._svc.shutdown_async()
        finally:
            for t in self.targets.values():
                t.socket.close()
