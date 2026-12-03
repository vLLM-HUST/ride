"""Negative controls for evidence reconciliation using a copy of real API receipts."""
import json
import pytest
import audit_9455 as audit


@pytest.mark.parametrize("case", ["unchanged_state", "cross_job", "changed_intent", "duplicate_chat", "wrong_crash"])
def test_reject_substituted_evidence(case, tmp_path, monkeypatch):
    events=audit.rows(audit.D/"g2-r1/effects.jsonl")
    if case=="unchanged_state":events[9]["data"]["state"]["phase"]="inactive"
    if case=="cross_job":events[9]["data"]["object"]["uid"]="another-job"
    if case=="changed_intent":events[5]["data"]["intent"]["parameters"]["endpoint"]="http://wrong.invalid"
    if case=="duplicate_chat":events[14]["data"]["id"]=events[10]["data"]["id"]
    if case=="wrong_crash":events[13]["data"]["job"]=events[0]["data"]["job"]
    (tmp_path/"g2-r1").mkdir()
    (tmp_path/"g2-r1/effects.jsonl").write_text("".join(json.dumps(e)+"\n" for e in events))
    monkeypatch.setattr(audit,"D",tmp_path)
    with pytest.raises((AssertionError,ValueError)):
        audit.audit_mod()
