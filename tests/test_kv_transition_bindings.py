"""The Serve resource identity can be partial while a replica is STARTING."""

import importlib.util
from pathlib import Path
from types import SimpleNamespace


def test_kv_observation_accepts_starting_replica_without_actor_identity():
    file = Path(__file__).resolve().parents[1] / "mods" / "serve-kv" / "ride_serve_kv" / "__init__.py"
    spec = importlib.util.spec_from_file_location("kv_transition_test", file)
    package = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(package)
    control = object.__new__(package.CacheControl)
    control.cfg = {"application": "scoped-app", "deployment": "scoped-model"}
    control.dashboard = SimpleNamespace(get=lambda _: {"applications": {"scoped-app": {
        "last_deployed_time_s": 1.0,
        "status": "RUNNING",
        "route_prefix": "/scoped",
        "deployments": {"scoped-model": {
            "status": "UPSCALING", "target_num_replicas": 2,
            "replicas": [
                {"replica_id": "existing", "actor_id": "current", "state": "RUNNING"},
                {"replica_id": "arriving", "state": "STARTING"},
            ],
        }},
    }}})
    observed = control.read_target()
    assert not observed["healthy"]
    assert observed["replicas"][0]["actor_id"] == "current"
    assert observed["replicas"][1] == {"replica_id": "arriving", "actor_id": None, "state": "STARTING"}
