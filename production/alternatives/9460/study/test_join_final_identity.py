"""Use archived real files from different model Jobs to exercise the release identity gates."""
import json
from pathlib import Path
from join_final_identity import audit


def test_cannot_join_sdk_from_another_model_job(tmp_path):
    base=Path(__file__).resolve().parents[1]/"control/evidence/recovered-9460"
    source=base/"metrics4"
    for name in ("operate_dual-start.json","operate_dual-status.json","operate_mixed-freeze.json",
                 "completed-workload","after-teardown","released-drivers.json","operations.jsonl"):
        (tmp_path/name).symlink_to(source/name)
    (tmp_path/"stopped.json").symlink_to(source/"operate_dual-stop.json")
    for src,dst in (("p8-accept.json","p8.json"),("p8-uninstalled.json","p8-uninstalled.json")):
        (tmp_path/dst).symlink_to(base/src)
    pin={"sha256":"f6c885d39c6b22dc4223664aac42c4c5c4675544225f51dd41bd6a086b1983bd"}
    (tmp_path/"request-candidate.json").write_text(json.dumps(pin))
    result=audit(tmp_path,pin)
    for gate in ("exported_evidence","engine_cancel","three_mods_stopped","application_removed_four_devices_idle"):
        assert result["gates"][gate]["status"]=="PASS",result["gates"][gate]
    assert result["gates"]["third_party_sdk"]["status"]=="FAIL"
    assert result["gates"]["queued_cancel"]["status"]=="NOT RUN"
