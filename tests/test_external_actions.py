import pytest
from ride.sdk.external_actions import ExternalActionOwner
from ride.sdk.objects import make_action, verify_action_result
from ride.sdk.journal import UnknownOutcome


def test_authorization_deduplication_and_unknown_after_restart(tmp_path):
    token=tmp_path/"key"
    token.write_text("x"*64)
    config=dict(id="mod",writer="operator",deployment="model",token_file=token,
                state_file=str(tmp_path/"state"),_sha256="configuration")
    def owner():return ExternalActionOwner(config,"KVState","reset_prefix_cache")
    first=owner()
    def observe():return {"deployed_at":123}
    def action(o,id):
        return make_action(o.snapshot(observe()),"reset_prefix_cache",{},operation_id=id,actor_id="operator")
    op=action(first,"a")
    effects=[]
    def effect(params,state):
        effects.append(1)
        return {"status":"ENGINE_RETURNED"}
    with pytest.raises(PermissionError): first.apply(op,"wrong",observe,effect)
    result=first.apply(op,token.read_text(),observe,effect)
    assert verify_action_result(op,result)==result
    second=owner()
    assert second.apply(op,token.read_text(),observe,effect)==result and effects==[1]
    op=action(second,"b")
    def ambiguous(*args):raise RuntimeError("reply unavailable")
    with pytest.raises(RuntimeError,match="unavailable"):second.apply(op,token.read_text(),observe,ambiguous)
    with pytest.raises(UnknownOutcome):owner().apply(op,token.read_text(),observe,effect)
    assert len(effects)==1
