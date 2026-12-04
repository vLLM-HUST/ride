from unittest.mock import Mock,patch
import pytest
from ride.sdk.serve_capacity import ServeCapacity

def application():
    return {"applications":{"demo":{"last_deployed_time_s":12,"external_scaler_enabled":True,"deployments":{"LLMServer:q":{"deployment_config":{"num_replicas":1},"target_num_replicas":1,"replicas":[{"replica_id":"r","state":"RUNNING"}]}}}}}

@pytest.fixture
def setup():
    config=application()
    with patch("ride.sdk.serve_capacity.PeerClient") as cls:
        peer=cls.return_value
        peer.get.return_value=config
        yield ServeCapacity("http://dashboard","demo","LLMServer:q"),peer,config["applications"]["demo"]

def test_actual_target_and_accepted_only(setup):
    adapter,peer,_=setup
    assert adapter.submit(1,2)["status"]=="ACCEPTED"
    peer.post.assert_called_once_with("/api/v1/applications/demo/deployments/LLMServer%3Aq/scale",{"target_num_replicas":2})

@pytest.mark.parametrize("failure",["external","other_deployment","app_policy","epoch","expected","shrink"])
def test_no_post_on_conflict(setup,failure):
    adapter,peer,app=setup
    expected=1
    if failure=="external":app["external_scaler_enabled"]=False
    if failure=="other_deployment":app["deployments"]["other"]={"deployment_config":{"autoscaling_config":{"min_replicas":1}}}
    if failure=="app_policy":app["deployed_app_config"]={"autoscaling_policy":{"policy_function":"x.y"}}
    if failure=="epoch":app["last_deployed_time_s"]=13
    if failure=="expected":expected=2
    if failure=="shrink":expected=app["deployments"]["LLMServer:q"]["target_num_replicas"]=2
    with pytest.raises(ValueError):adapter.submit(expected,1)
    peer.post.assert_not_called()
