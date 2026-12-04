import json
from pathlib import Path
import shutil

import pytest

from audit_campaign import inspect


EVIDENCE=Path(__file__).resolve().parent/"evidence/maintenance6"


def test_archived_release_matches_all_four_real_generations():
    result=inspect(EVIDENCE/"receipts",EVIDENCE)
    assert len(result["physical_devices"])==4
    assert {s["source"] for s in result["stages"].values()}=={
        "c23b9d77c2bf9008e1132bb23f591aa46822820f","c8a4869ccb716c2c3b9dc3eabe5014b3533bbadb"}
    assert len({c["id"] for s in result["stages"].values() for c in s["responses"]})==16


def test_client_request_from_different_service_is_rejected(tmp_path):
    target=tmp_path/"evidence";shutil.copytree(EVIDENCE,target)
    p=target/"coder-client.json";record=json.loads(p.read_bytes());record["model_job"]="unrelated"
    p.write_text(json.dumps(record))
    with pytest.raises(ValueError,match="Coder client scope differs"):
        inspect(target/"receipts",target)
