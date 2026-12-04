"""Read the live four-card vacancy after all primary and matched stock windows finish."""
import argparse
import json
import os

from bridge import ARTIFACT,HERE,STUDY,VARIANT,check,current,get,read,sha
from devices import physical
from shape import manager


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--expected-run",required=True)
    p.add_argument("--expected-runtime",required=True)
    p.add_argument("--management-job",required=True)
    p.add_argument("--manifest-sha256",required=True)
    a=p.parse_args()
    active,token=current(a.expected_run)
    client,status,secret=manager(active,token)
    check(status["run_id"]==a.expected_runtime and secret.parent.name==a.management_job,"different management owner")
    root=STUDY/a.expected_run
    check(sha(root/"study/frozen.json")==a.manifest_sha256,"frozen study changed")
    checkpoint=read(root/"orchestration/checkpoint.json")
    done=read(root/"9460-formal.json")
    jobs=read(root/"study/frozen.json")["jobs"]
    check(done["seal"]==checkpoint["seal"]==a.manifest_sha256 and
          done["completed"]==[r["key"] for r in jobs] and len(jobs)==324 and
          checkpoint["completed"]==324 and checkpoint["owner"] is None and
          checkpoint["phase"] in ("FINISHED","FINISHED_WITH_NEGATIVE_RESULTS"),"primary windows or ownership incomplete")
    apps=get(active["dashboard"]+"/api/serve/applications/",token)["applications"]
    entries=get(active["dashboard"]+"/api/jobs/",token)
    table={r["submission_id"]:r for r in entries if r.get("submission_id")}
    running=[k for k,r in table.items() if r["status"] in ("PENDING","RUNNING")]
    check(not apps and running==[a.management_job],"workspace not vacant except verified RIDE manager")
    mods=[r["job_id"] for r in status["controllers"] if r["job_status"] in ("RUNNING","PENDING")]
    models=[r["job_id"] for r in status["model_services"] if r["job_status"] in ("RUNNING","PENDING")]
    check(not mods and not models,"unretired Mod or model")
    stock="ride-stock-controls-"+a.expected_run.split("-")[-1]+"-"+VARIANT[:12]
    stock_id=table[stock]
    stock_home=ARTIFACT/a.expected_run/"stock-controls"
    completed=read(stock_home/"completed.json")
    check(stock_id["status"]=="SUCCEEDED" and completed==dict(original_seal=a.manifest_sha256,completed=162,modes=[0,1]),
          "unverified stock controls")
    primary=table[checkpoint["job"]]
    check(primary["status"]=="SUCCEEDED" or (primary["status"]=="FAILED" and
          checkpoint.get("original_audit")=="unbracketed" and
          checkpoint["negative_audit_sha256"]==sha(root/"study/unbracketed-primary.json")),
          "unexpected primary terminal state")
    import ray
    ray.init(address=active["gcs"],logging_level="ERROR")
    check(ray.get_runtime_context().gcs_address==active["gcs"] and ray.available_resources().get("NPU")==4,"wrong GCS or NPU reservation")
    bound=read(root/"study/binding.json")
    devices=physical(ray,read(HERE/"npu-pods.json"),bound["npu_devices"])
    check(len(devices)==4 and len({(d["host"],d["pci"]) for d in devices})==4 and
          all(not d["processes"] for d in devices),"physical drivers not free")
    print(json.dumps(dict(schema="ride.9460.graph-handoff/v1",generation=a.expected_run,runtime=a.expected_runtime,
        management_job=a.management_job,manager_owner=read(secret.parent/"runtime-owner.json"),seal=a.manifest_sha256,
        primary=dict(job=checkpoint["job"],status=primary["status"],completed=324,
                     gate="PASS" if checkpoint["phase"]=="FINISHED" else "FAIL"),
        stock=dict(job=stock,status=stock_id["status"],completed=162,gate="PASS"),
        stock_gate_definition="All 162 matched measurements completed; this field does not assert a speedup.",
        available_npu=4,applications=apps,active_mod_jobs=mods,active_model_jobs=models,submitted_jobs=running,devices=devices)))


if __name__=="__main__":
    os.umask(0o077)
    main()
