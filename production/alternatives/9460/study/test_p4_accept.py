import json
from pathlib import Path
import pytest
from p4_accept import audit


def fixture(out):
    def dump(name,row):
        (out/name).write_text(json.dumps(row))
    def device(i,live):
        return dict(host="host"+str(i//2),pci="pci"+str(i),uid="pod"+str(i),node=str(i),processes=[{"host_pid":i+1}] if live else [])
    def replica(i):
        return dict(node_id=str(i),pid=i+1,actor_id=str(i),replica_id="r"+str(i),state="RUNNING")
    zero=[device(i,False) for i in range(4)]
    dump("physical-before.json",zero);dump("physical-after.json",zero)
    for step,n in enumerate([1,2,4,1]):
        snap=dict(application="demo",deployment="LLMServer",deployed_at=1,target=n,ready=n,replicas=[replica(i) for i in range(n)])
        dump(f"point-{step}.json",dict(serve=snap,available_npu=4-n,devices=[device(i,i<n) for i in range(4)]))
    for n in [2,4,1]:
        dump(f"action-{n}.json",dict(sent=2,acknowledged=3,action=dict(operation_id=str(n),parameters={"target":n}),
                                    receipt=dict(operation_id=str(n),result=dict(status="ACCEPTED",target=n))))
    requests=[dict(request=str(i),http=200,done=True,tokens={"completion_tokens":512,"prompt_tokens":5},
                   content_chunks=4,first=1,end=4) for i in range(16)]
    dump("workload.json",dict(requests=requests))
    dump("replica-access.json",[dict(node=str(i),logs=[f"demo_LLMServer r{i} {j} -- CALL chat OK" for j in range(i,16,4)]) for i in range(4)])
    return requests


def test_requires_actual_drain_and_all_hardware(tmp_path):
    rows=fixture(tmp_path)
    assert len(audit(tmp_path)["retired_live_streams"])==12
    for r in rows:r["first"]=4
    (tmp_path/"workload.json").write_text(json.dumps(dict(requests=rows)))
    with pytest.raises(ValueError,match="retired replica"):audit(tmp_path)
    fixture(tmp_path)
    after=json.loads((tmp_path/"physical-after.json").read_bytes())
    after[2]["processes"]=[{"host_pid":778}]
    (tmp_path/"physical-after.json").write_text(json.dumps(after))
    with pytest.raises(ValueError,match="still occupied"):audit(tmp_path)


@pytest.mark.parametrize("unfinished",[
    {"done":False,"first":None,"end":1,"error":"ConnectError"},
    {"http":200,"done":True,"tokens":None,"content_chunks":1,"first":1,"end":4},
])
def test_stream_without_http_or_usage_is_a_recorded_negative(tmp_path,unfinished):
    rows=fixture(tmp_path)
    rows[0]=dict(request=rows[0]["request"],**unfinished)
    (tmp_path/"workload.json").write_text(json.dumps(dict(requests=rows)))
    with pytest.raises(ValueError,match="missing or interrupted stream"):
        audit(tmp_path)
