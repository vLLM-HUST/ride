"""Model/Serve ID mapping, including the actual punctuation in the 9460 Dashboard."""
import pytest
from model_deployments import at_route, resolve


@pytest.mark.parametrize("name",["LLMServer:qwen-0_5b","LLMServer:qwen-0.5b"])
def test_private_and_legacy_dashboard_deployment(name):
    app={"actual":{"route_prefix":"/owned","deployments":{"OpenAiIngress":{},name:{},"LLMServer:qwen-7b":{}}}}
    assert at_route(app,"actual","http://127.0.0.1/owned",["qwen-0.5b","qwen-7b"])=={
        "qwen-0.5b":name,"qwen-7b":"LLMServer:qwen-7b"}
    with pytest.raises(ValueError,match="route"):
        at_route(app,"actual","http://127.0.0.1/foreign",["qwen-0.5b"])


def test_refuse_ambiguous_or_missing_live_ids():
    with pytest.raises(ValueError,match="one live"):
        resolve(["LLMServer:qwen-0.5b","LLMServer:qwen-0_5b"],["qwen-0.5b"])
    with pytest.raises(ValueError,match="collide"):
        resolve(["LLMServer:x--y_z"],["x/y.z","x--y_z"])
    with pytest.raises(ValueError,match="one live"):
        resolve(["OpenAiIngress"],["qwen-0.5b"])
