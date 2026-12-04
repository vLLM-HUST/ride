import pytest
from inspect_mixed import audit,proof


def test_unexecuted_cannot_pass(tmp_path):
    result=audit(tmp_path,"0"*64)
    assert result["status"]=="NOT RUN" and "mixed-run/effects.jsonl" in result["missing"]


def test_cache_counts_require_same_replica_and_real_queries():
    def segment(replica,hits):
        return dict(before=dict(replica_id=replica,queries=0,hits=0),
                    after=dict(replica_id=replica,queries=300,hits=hits))
    effect=dict(before={},after={},receipt={"result":{"status":"ENGINE_RETURNED"}},
                samples=[segment("A",180),segment("A",3),segment("A",180)])
    proof("kv.reset",effect)
    effect["samples"][1]=segment("B",3)
    with pytest.raises(ValueError):proof("kv.reset",effect)
    effect["samples"][1]=segment("A",48)
    with pytest.raises(ValueError):proof("kv.reset",effect)
