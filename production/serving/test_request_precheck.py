from time import time
import pytest
from request_precheck import binding,valid_observation


def test_never_silently_enable_partial_request_binding():
    args=("host:18379","app","LLMServer:qwen-7b","qwen-7b","http://127.0.0.1:18675")
    assert binding({},*args) is None
    with pytest.raises(ValueError,match="partial"):
        binding({"request_metrics":{}},*args)
    with pytest.raises(ValueError,match="wrong"):
        binding({"request_metrics":{},"request_wheel_sha256":"other","request_overlay":"/tmp"},*args)


def test_precheck_requires_real_current_engine_identity():
    target=dict(application="app",deployment="dep",model="m")
    sample=dict(**target,sampled_at=time(),replicas=[dict(replica_id="r",worker_id="w",node_id="n")],
                kv_capacity_tokens=1024,kv_usage_fraction=.3,running_requests=1,waiting_requests=2)
    status={"engine_metrics":{"member":dict(healthy=True,source="ray-serve-vllm",last_observation=sample,error=None)}}
    assert valid_observation(status,"member",target)==sample
    sample["sampled_at"]-=100
    assert valid_observation(status,"member",target) is None
    sample["deployment"]="wrong"
    with pytest.raises(ValueError,match="different target"):valid_observation(status,"member",target)


def test_static_geometry_requires_exact_actor_identity_and_capacity(tmp_path):
    import json
    from geometry_precheck import bound_records
    target=dict(geometry_dir=str(tmp_path),application="app",deployment="dep",model="m")
    rep=dict(replica_id="R",actor_id="a"*32,worker_id="b"*56,node_id="n",pid=42,block_size=128,num_gpu_blocks=80)
    fname=rep["actor_id"]+"-"+rep["worker_id"]+".json"
    record=dict(schema="ride.engine-kv-geometry/v1",application="app",deployment="dep",model="m",**rep)
    path=tmp_path/fname
    path.write_text(json.dumps(record))
    observed=dict(geometry_source="engine-init-record",replicas=[rep],kv_capacity_tokens=10240)
    assert bound_records(observed,target)["R"]["capacity"]==10240
    observed["kv_capacity_tokens"]-=1
    with pytest.raises(ValueError,match="capacity mismatch"):bound_records(observed,target)
    path.write_text(json.dumps(dict(record,pid=43)))
    with pytest.raises(ValueError,match="process changed"):bound_records(observed,target)


def test_idle_sampler_needs_fresh_timestamp_and_current_worker():
    from geometry_precheck import samples_for_replica
    identity=dict(replica_id="r",worker_id="w")
    labels='{ReplicaId="r",WorkerId="w"}'
    rows={n:v for n,v in [("num_requests_running",0),("num_requests_waiting",0),("kv_cache_usage_perc",0),("sampled_at_seconds",time()-2)]}
    def scrape():
        return "\n".join("ray_ride_vllm_"+n+labels+" "+str(v) for n,v in rows.items())
    assert samples_for_replica(scrape(),identity,True)["ray_ride_vllm_num_requests_running"]==0
    assert samples_for_replica(scrape(),dict(identity,worker_id="other"),True) is None
    rows["sampled_at_seconds"]-=60
    assert samples_for_replica(scrape(),identity,True) is None


def test_persistent_stream_accounting_must_match_peer(tmp_path):
    import sqlite3,json
    from stream_precheck import accounting
    db=tmp_path/"state.sqlite"
    with sqlite3.connect(db) as c:
        c.execute("create table metadata(key text,value text)")
        c.execute("insert into metadata values('state',?)",(json.dumps(dict(inflight=0,unknown_requests=1)),))
    class Peer:
        def get(self,path):return dict(unknown_requests=1,active_requests=0)
    assert accounting(Peer(),db,1)["sqlite_unknown"]==1
    with pytest.raises(ValueError,match="journal"):accounting(Peer(),db,0)


def test_stream_candidates_match_frozen_wheel_descriptors():
    import json
    import hashlib
    from pathlib import Path
    from stream_precheck import HANDOFF_WHEEL, HANDOFF_MODULE, STREAM_CANDIDATES, WHEEL,TRACE_WHEEL

    folder = Path(__file__).resolve().parents[1] / "wheels"
    for version, pin in ((5, WHEEL), (6, HANDOFF_WHEEL), (7, TRACE_WHEEL)):
        row = json.loads((folder / f"9460-request-metrics{version}.json").read_bytes())
        assert row["sha256"] == pin == hashlib.sha256((folder / row["wheel"]).read_bytes()).hexdigest()
        assert all(row["source_sha256"][name] == digest for name, digest in STREAM_CANDIDATES[pin].items())
        if version >= 6:
            assert row["source_sha256"]["ray_metrics.py"] == HANDOFF_MODULE
            assert {"ride_membership.py", "stateless_routing.py"} <= STREAM_CANDIDATES[pin].keys()
