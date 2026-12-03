import pytest
from ride.scoped_actions import apply, grants_by_actor
from ride.sdk.objects import make_snapshot, make_action
from ride.sdk.client import ApiError


def test_second_writer_rejected_even_for_different_action():
    g=dict(actor='a',owner_uid='epoch',instance='r1',parameters={'job_id':'j1'},expected_state={'phase':'active'})
    with pytest.raises(ValueError,match='Conflicting'):
        grants_by_actor([g,{**g,'actor':'b','action':'drain'}])


def test_expired_and_out_of_scope_never_write():
    before=make_snapshot('Instance','r1',None,'instance','epoch','v1',{}, {})
    intent=make_action(before,'activate',{'job_id':'j1'},operation_id='i1',actor_id='policy')
    class Peer:
        def result(self, key):raise ApiError(404,'missing')
        def observe_instance(self,name):return before
    grant=dict(owner='instance',owner_uid='epoch',actor='policy',instance='r1',action='activate',
               parameters={'job_id':'j1'},max_lifetime_seconds=4)
    proposal=dict(intent=intent,expires_at=8)
    assert apply(grant,proposal,Peer(),now=lambda:9)['status']=='REJECTED'
    assert apply({**grant,'actor':'other'},proposal,Peer())['reason']=='outside grant'


def test_cpu_executor_readback_and_duplicate_reconcile():
    from ride.sdk import StateClient
    from ride.sdk.testing import StatePeerFixture
    class Fixture(StatePeerFixture):
        def call(self,path,body):return {"activated":True}
    peer=Fixture()
    try:
        states=StateClient(peer)
        snap=states.observe_instance("s")
        params={"replica":"s","job_id":"j1"}
        action=make_action(snap,"activate",params,operation_id="first",actor_id="m")
        grant=dict(actor="m",owner=snap["owner_id"],owner_uid=snap["owner_uid"],instance="s",
                   action="activate",parameters=params,expected_state={"phase":"active","job_id":"j1"},max_lifetime_seconds=5)
        proposal={"intent":action,"expires_at":4}
        first=apply(grant,proposal,states,now=lambda:1)
        assert first["status"]=="APPLIED" and len(peer.envelopes)==1
        assert apply(grant,proposal,states,now=lambda:20)["receipt"]==first["receipt"]
        assert len(peer.envelopes)==1
        assert apply({**grant,"expected_state":{"phase":"draining"}},proposal,states)["status"]=="UNKNOWN"
    finally:
        peer.close()
