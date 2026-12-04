import copy
import hashlib
import json
from pathlib import Path
import pytest
import release

def operator(tmp_path):
    st=release.State(tmp_path)
    product=release.candidate()
    profile=product["profile"]
    models={key:{"sha256":"0"*64,"files":{"config.json":{"sha256":m["config_sha256"]}}} for key,m in profile["models"].items()}
    release.save(st.root/"model-lock.json",dict(session=profile["session"],nodes=profile["nodes"],
                 workers=[{"ip":n,"models":models} for n in profile["nodes"]]))
    return st,product


def test_compiled_capsule_and_off_by_default(tmp_path):
    st,p=operator(tmp_path)
    st.reserve("deploy",p)
    target=st.row["pending"]["target"]
    actual=release.State(tmp_path).release(target)
    code=release.code_for(target["run"],actual)
    compile(code,"submitted.py","exec")
    compile(actual["member"],"member.py","exec")
    assert len(actual["profile"]["models"])==2
    assert actual["profile"]["production_policies"]==[]
    assert "management_token_file" in actual["member"]
    assert all("tree_sha256" in m for m in actual["profile"]["models"].values())
    assert actual["embedded"].keys() <= actual["profile"]["wheels"].keys()
    with pytest.raises(RuntimeError):st.reserve("deploy",p)
    with pytest.raises(ValueError):release.code_for("../run",actual)


def test_different_node_or_release_bytes_fail_closed(tmp_path):
    st,p=operator(tmp_path)
    path=st.root/"model-lock.json"
    lock=json.loads(path.read_text())
    lock["workers"][0]["models"]["qwen-0.5b"]["sha256"]="7"*64
    release.save(path,lock)
    with pytest.raises(ValueError):st.reserve("deploy",p)
    assert not st.path.exists()


def test_conditional_upgrade_switch_and_rollback(tmp_path):
    st,p=operator(tmp_path)
    st.reserve("deploy",p)
    old=st.row["pending"]["target"]
    st.row["pending"]=None;st.row["current"]=old
    with pytest.raises(ValueError):st.reserve("remove",None,"foreign")
    with pytest.raises(ValueError):st.reserve("upgrade",p,old["run"])
    st.reserve("switch",release.candidate(shape="capacity"),old["run"])
    op=st.row["pending"]
    assert len(st.release(op["target"])["profile"]["models"])==1
    assert st.release(op["target"])["profile"]["routing_env"]=={"RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING":"0"}
    assert op["phase"]=="remove" and op["old"]==old
    st.row.update(current=op["target"],previous=old["capsule"],pending=None)
    st.reserve("rollback",None,op["target"]["run"])
    assert st.row["pending"]["target"]["capsule"]==old["capsule"]


def test_recover_does_not_retry_uncertain_running_job(tmp_path,monkeypatch):
    st,p=operator(tmp_path);st.reserve("deploy",p)
    t=st.row["pending"]["target"]
    monkeypatch.setattr(release,"check_platform",lambda _:None)
    monkeypatch.setattr(release,"fetch_job",lambda _:{"status":"RUNNING"})
    monkeypatch.setattr(release,"owned_job",lambda *args,**k:{"status":"RUNNING"})
    with pytest.raises(ValueError,match="live"):release.recover(st,t["run"])
    assert st.row["pending"]["target"]==t


def test_wrong_job_source_never_stopped(monkeypatch):
    monkeypatch.setattr(release,"fetch_job",lambda _:dict(submission_id="job",entrypoint="different"))
    with pytest.raises(ValueError):release.owned_job("job","source")


def test_frozen_sources_and_check_coverage():
    p=release.candidate(shape="native")
    assert {k:release.sha(v.encode()) for k,v in p["checks"].items()}==p["profile"]["check_files"]
    assert p["profile"]["shape"]=="native" and len(p["profile"]["models"])==1
    assert "benchmarks/v01/chat.py" in p["checks"] and "benchmarks/v01/programs.py" in p["checks"]


def test_qualification_wheel_isolated_to_mixed_and_bounded_source(tmp_path):
    mixed=release.candidate(shape="mixed")
    basic=release.candidate(shape="dual")
    third_party="ride_readiness_history_mod-0.1.0-py3-none-any.whl"
    assert mixed["profile"]["wheels"][third_party]=="246a5ec9873f06a94ea54d9e8744ca2c02e87fc2b2ffcf0387102dfaf5d6d5e3"
    assert third_party not in basic["profile"]["wheels"]
    st,_=operator(tmp_path);st.reserve("deploy",basic)
    run=st.row["pending"]["target"]["run"]
    assert len(release.access.lifecycle.entrypoint(run,release.code_for(run,basic)).encode())<8192
    compile(release.launch_payload(run,basic),"<staged>","exec")
    st.row.update(current=st.row["pending"]["target"],pending=None)
    st.reserve("switch",mixed,run)
    assert st.row["pending"]["target"]["run"]!=run


def test_external_wheel_record_retirement_and_rejection(tmp_path):
    import shutil
    import zipfile
    from retire_addon import DIGEST, WHEEL, retire_site
    temp=tmp_path/"ride-production-test"
    temp.mkdir(mode=0o700)
    site=temp/"addon-site";site.mkdir()
    (temp/"run-binding").write_text("prod-test")
    wheel=release.ROOT/"production/review/dist"/WHEEL
    shutil.copy(wheel,temp/WHEEL)
    with zipfile.ZipFile(wheel) as z:z.extractall(site)
    core=temp/"site";core.mkdir();(core/"unchanged").write_text("core")
    assert retire_site("prod-test",False,site)["record_files"]==7
    with pytest.raises(ValueError):retire_site("wrong",True,site)
    foreign=site/"foreign";foreign.touch()
    with pytest.raises(ValueError):retire_site("prod-test",True,site)
    foreign.unlink()
    assert retire_site("prod-test",True,site)["wheel"]==DIGEST
    assert not site.exists() and retire_site("prod-test",True,site)["status"]=="removed"
    assert (core/"unchanged").read_text()=="core"


def test_abandoning_failed_initial_deploy_does_not_revive_explicitly_removed_release(tmp_path,monkeypatch):
    st,p=operator(tmp_path)
    st.row["previous"]="a"*64
    st.reserve("deploy",p)
    run=st.row["pending"]["target"]["run"]
    monkeypatch.setattr(release,"check_platform",lambda _:None)
    monkeypatch.setattr(release,"fetch_job",lambda _:None)
    monkeypatch.setattr(release,"proof",lambda *args:{"observed":{"outer_free_gpus":4}})
    release.recover(st,run)
    assert st.row["pending"] is None and st.row["current"] is None


def test_generation_export_has_two_named_receipts(tmp_path):
    from generation_export import read_page
    run=tmp_path/"prod-test";run.mkdir(mode=0o700)
    target=run/"results/p3-cancel/events.jsonl";target.parent.mkdir(parents=True)
    target.write_bytes(b"{}\n")
    assert read_page(run,run.name,"p3-cancel",0,3)["size"]==3
    with pytest.raises(KeyError):read_page(run,run.name,"../../management.token",0,3)
    target.unlink();target.symlink_to(tmp_path/"other")
    with pytest.raises(ValueError):read_page(run,run.name,"p3-cancel",0,3)
