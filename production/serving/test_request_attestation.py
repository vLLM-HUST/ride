"""Validate Request telemetry qualification without exercising any model or performance gate."""
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import patch
import json

import capacity_arm


def test_legacy_capacity_cannot_pass_without_recent_cache_geometry():
    row=dict(healthy=True,monitoring=True,cache_config=dict(block_size=16,num_gpu_blocks=4,total_tokens_capacity=64),
             metrics=dict(num_requests_running=0,num_requests_waiting=0,kv_cache_usage_perc=.8,last_updated=42))
    assert capacity_arm.valid_sample(row,43)
    assert not capacity_arm.valid_sample(row,65)
    row["cache_config"]["total_tokens_capacity"]=63
    assert not capacity_arm.valid_sample(row,43)


def test_ray_candidate_requires_two_distinct_samples_tied_to_actual_replica(tmp_path,monkeypatch):
    import time
    import httpx
    binding=dict(application="app",deployment="LLMServer:qwen",model="qwen",dashboard="http://localhost:8265")
    member=dict(job_id="j",phase="active")
    real=dict(replica_id="r",worker_id="w",node_id="n")
    observations=[]
    def respond(req):
        if req.url.path=="/identity":row={"source_sha256":{"ray_metrics.py":"abc"}}
        elif req.url.path=="/metrics":row={"backends":{"model":{"healthy":True,"monitoring":True}}}
        elif req.url.path=="/status":
            observation=dict(application="app",deployment="LLMServer:qwen",model="qwen",sampled_at=time.time(),deployed_at=1,
                             kv_capacity_tokens=32,kv_usage_fraction=.2,running_requests=0,waiting_requests=0,
                             replicas=[dict(real,worker_id="stale") if len(observations)==1 else real])
            observations.append(observation)
            row=dict(members={"q":member},engine_metrics={"q":dict(source="ray-serve-vllm",healthy=True,last_observation=observation)})
        else:row=dict(applications={"app":{"last_deployed_time_s":1,"deployments":{"LLMServer:qwen":{"replicas":[dict(real,state="RUNNING")]}}}})
        return httpx.Response(200,json=row)
    monkeypatch.setenv("RAY_AUTH_TOKEN","unit-test")
    http=httpx.Client(transport=httpx.MockTransport(respond))
    with patch.object(httpx,"Client",return_value=nullcontext(http)):
        capacity_arm.attest_request("http://localhost:1","model",dict(id="q",job_id="j"),tmp_path,binding,1,dict(metrics_source_sha256="abc"))
    receipt=json.loads((tmp_path/"request-health.json").read_bytes())
    assert len(observations)==4 and len(receipt["samples"])==2
    assert all(row["replicas"]==[real] for row in receipt["samples"])
