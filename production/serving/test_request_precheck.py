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
