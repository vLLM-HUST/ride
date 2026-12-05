from pathlib import Path
import json
import pytest
import trace144


def test_requires_source_ids_on_the_exact_model_worker(tmp_path, monkeypatch):
    source=Path(__file__).resolve().parents[1]/"recovery/generation3/graph6/window-originals/primary"
    monkeypatch.setattr(trace144,"TOOLS",Path(__file__).resolve().parents[3]/"serving")
    for arm in ("ray-default","ride-request"):
        folder=source/("r0-n1-m0-"+arm)
        dest=tmp_path/arm
        dest.mkdir()
        for name in ("before.json","after.json","requests.jsonl","replica-access.json"):
            (dest/name).write_bytes((folder/name).read_bytes())
        b=json.loads((dest/"before.json").read_bytes())
        # The public snapshots identify a replica by pid and its node. Supplement
        # the historical summary fixture with an actor ID expected by the .7 readback.
        for r in b["replicas"]:r.setdefault("actor_id","synthetic-unit-actor")
        for name in ("before.json","after.json"):(dest/name).write_text(json.dumps(b))
        if arm=="ray-default":
            assert trace144.exact_join(dest)["matched"]==144
        else:
            with pytest.raises(ValueError,match="unmatched client request IDs"):
                trace144.exact_join(dest)
