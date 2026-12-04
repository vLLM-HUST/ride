"""Exercise the actual PrefixCopy, KVController, LMCacheProvider and Journal with a wire fixture."""
import pytest
from kv_controller.controller import KVController
from kv_controller.lmcache import LMCacheProvider
from ride_serve_kv import prefix


class CacheWire:
    def __init__(self):
        self.layout = {"source-instance": 256, "target-instance": 0}
        self.calls = []
        self.behavior = "copy"

    def post(self, path, body):
        self.calls.append((path, body))
        if path == "/health":
            return {"error_codes": {"0": int(self.behavior == "unhealthy")}}
        if path == "/lookup":
            return {"layout_info": {k: ["LocalCPUBackend", n] for k, n in self.layout.items()}}
        assert path == "/move"
        assert body == {"old_position": ["source-instance", "LocalCPUBackend"],
                        "new_position": ["target-instance", "LocalCPUBackend"],
                        "copy": True, "tokens": list(range(256))}
        if self.behavior != "ack_without_copy":
            self.layout["target-instance"] = len(body["tokens"])
        if self.behavior == "destructive_move":
            self.layout.pop("source-instance")
        return {"event_id": "fixture-event", "num_tokens": len(body["tokens"])}


@pytest.fixture
def target(tmp_path, monkeypatch):
    wire = CacheWire()
    monkeypatch.setattr(prefix, "PeerClient", lambda endpoint, token: wire)
    key = tmp_path / "key"
    key.write_text("test-only")
    replicas = {rid: {"actor_id": f"{rid}-actor", "instance_id": f"{rid}-instance"}
                for rid in ("source", "target")}
    observed = {"replicas": [dict(replica_id=k, actor_id=v["actor_id"], state="RUNNING")
                             for k, v in replicas.items()]}
    mod = prefix.PrefixCopy({"state_file": tmp_path / "owner", "lmcache": {
        "replicas": replicas, "revision": LMCacheProvider.revision, "chunk_size": 256,
        "token_file": str(key), "endpoint": "http://127.0.0.1", "backend_kind": "lmcache-p2p"}})
    assert isinstance(mod.backend, KVController)
    yield mod, wire, observed
    mod.backend.journal.close()


def execute(mod, observed):
    return mod.execute("copy-test", {"source": "source", "target": "target",
                                    "tokens": list(range(256))}, observed)


def test_source_retention_target_growth_and_journal(target):
    mod, wire, observed = target
    receipt = execute(mod, observed)
    assert receipt["status"] == "VERIFIED_PREFIX_COPY"
    assert receipt["target_before"] == 0
    assert receipt["source_retained"] is True and receipt["verified_tokens"] == 256
    assert receipt["event_id"] == "fixture-event"
    assert [p for p, _ in wire.calls] == ["/health", "/health", "/lookup", "/move", "/lookup"]
    assert wire.layout == {"source-instance": 256, "target-instance": 256}
    assert mod.backend.journal.snapshot()["copies"]["copy-test"]["status"] == "COMPLETED"


@pytest.mark.parametrize(("behavior", "message"), [
    ("ack_without_copy", "destination"), ("destructive_move", "source")])
def test_false_backend_acks_remain_unknown(target, behavior, message):
    mod, wire, observed = target
    wire.behavior = behavior
    with pytest.raises(ValueError, match=message):
        execute(mod, observed)
    assert mod.backend.journal.snapshot()["copies"]["copy-test"]["status"] == "UNKNOWN"
    assert mod.backend.journal.completed_operations() == []


@pytest.mark.parametrize("condition", ["stale-target", "partial-source", "unhealthy"])
def test_no_move_after_failed_preflight(target, condition):
    mod, wire, observed = target
    if condition == "stale-target":
        observed["replicas"][1]["actor_id"] = "replacement"
    elif condition == "partial-source":
        wire.layout["source-instance"] = 255
    else:
        wire.behavior = "unhealthy"
    with pytest.raises(ValueError):
        execute(mod, observed)
    assert not any(p == "/move" for p, _ in wire.calls)
    assert mod.backend.journal.snapshot()["copies"] == {}
