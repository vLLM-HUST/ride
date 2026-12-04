import json
from pathlib import Path

from adjudicate import review
from verify_supplement import check_reports


HERE=Path(__file__).resolve().parent
FORMAL=HERE.parent/"control/evidence/recovered-9460/metrics6cross"


def test_actual_archived_formal_and_cpu_evidence():
    result=review(FORMAL,HERE)["checks"]
    assert {key for key,val in result.items() if val["status"]=="PASS"} >= {"P1.1","P1.2","P1.3","P3.1","P3.3","P7.3"}
    assert result["P3.2"]["status"]!="PASS" and result["P3.4"]["status"]!="PASS"


def test_empty_supplement_cannot_pass(tmp_path):
    (tmp_path/"manifest.json").write_text(json.dumps(dict(model_job="m",application="a",sha256={})))
    result=check_reports(tmp_path)
    assert not any(item["status"]=="PASS" for item in result["checks"].values())
