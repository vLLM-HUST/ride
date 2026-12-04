from types import SimpleNamespace

import pytest
from ride_serve_kv import CacheControl, CacheOwner
from ride_serve_kv.prefix import PrefixCopy


def test_actor_surface_and_default_denial():
    assert {name for name in vars(CacheOwner) if not name.startswith("__")} == {"apply","observe"}
    cache=CacheControl.__new__(CacheControl)
    cache.mode="observe"
    with pytest.raises(PermissionError):
        cache.apply({},None)


def test_routable_app_cannot_reset():
    cache=CacheControl.__new__(CacheControl)
    cache.epoch=1
    cache.mode="reset_prefix_cache"
    observed=dict(healthy=True,deployed_at=1,route_prefix="/",target=1,replicas=[dict(state="RUNNING")])
    cache.owner=SimpleNamespace(apply=lambda r,c,o,e:e({},observed))
    with pytest.raises(ValueError,match="isolated"):
        cache.apply({},None)


def test_copy_rejects_replaced_replica():
    copy=PrefixCopy.__new__(PrefixCopy)
    copy.instances={"a":{"actor_id":"1"},"b":{"actor_id":"2"}}
    with pytest.raises(ValueError,match="replaced"):
        copy.execute("copy",dict(source="a",target="b",tokens=[1]*256),
                     {"replicas":[dict(replica_id="a",actor_id="3",state="RUNNING")]})
