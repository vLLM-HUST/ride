"""Join final live vacancy and independently verified original evidence for the service operator."""
import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path
from read_transport import retry
from operate import DEPLOY,HERE,K,call,install


def sha(path):
    d=hashlib.sha256()
    with path.open("rb") as fp:
        for block in iter(lambda:fp.read(1024*1024),b""):d.update(block)
    return d.hexdigest()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory",type=Path)
    a=parser.parse_args();d=a.directory.resolve()
    def read(path):return json.loads(path.read_bytes())
    manager=read(d/"runtime.json");seal=read(d/"freeze-receipt.json")["sha256"]
    originals=d/"window-originals"
    jobs=read(d/"frozen.json")["jobs"]
    groups={"primary":jobs,"stock-proxy-0":[j for j in jobs if j["arm"]=="ray-default"],
            "stock-proxy-1":[j for j in jobs if j["arm"]=="ray-default"]}
    required={"requests.jsonl","resources.jsonl","before.json","after.json","replica-access.json","run.json","npu-attestation.json"}
    transfers={(r["group"],r["key"],r["file"]):r for r in map(json.loads,(originals/"transfers.jsonl").read_text().splitlines())}
    for group,items in groups.items():
        for item in items:
            folder=originals/group/item["key"]
            for filename in required:
                rec=transfers[group,item["key"],filename]
                if sha(folder/filename)!=rec["sha256"]:raise ValueError("original local window changed")
    if sha(d/"frozen.json")!=seal or not (d/"stock.tar.gz").is_file():raise ValueError("required paired archive or seal missing")
    head,cap=retry(lambda:install({name:HERE/name for name in ("graph_handoff.py","shape.py","devices.py")}))
    result=retry(lambda:call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",cap+"/graph_handoff.py",
                 "--expected-run",manager["private_run"],"--expected-runtime",manager["runtime"],
                 "--management-job",manager["management_job"],"--manifest-sha256",seal],capture_output=True))
    row=json.loads(result.stdout)
    proof=d/"post-campaign-state.json"
    def save(path,value):
        with tempfile.NamedTemporaryFile(mode="w",dir=d,delete=False) as fp:
            try:
                json.dump(value,fp,sort_keys=True,indent=2);fp.write("\n");fp.flush();os.fsync(fp.fileno())
                os.link(fp.name,path)
            finally:os.unlink(fp.name)
    if proof.exists():
        if proof.is_symlink():raise ValueError("linked vacancy receipt")
        earlier=read(proof)
        def identity(v):
            fields={k:x for k,x in v.items() if k!="devices"}
            fields["devices"]=[(r["uid"],r["host"],r["pci"],r["processes"]) for r in v["devices"]]
            return fields
        if identity(earlier)!=identity(row):raise ValueError("live owner or device inventory changed")
        row=earlier
    else:
        save(proof,row)
    row["evidence"]={n:sha(d/n) for n in ("post-campaign-state.json","runtime.json","frozen.json","freeze-receipt.json","stock.tar.gz",
                         "window-originals/transfers.jsonl","observation/first-window.json","observation/observation.jsonl")}
    path=d/"final-handoff.json"
    if path.exists():
        if path.is_symlink() or read(path)!=row:raise ValueError("final evidence changed")
    else:save(path,row)
    signed=dict(handoff_to="serving",released=True,generation=row["generation"],runtime=row["runtime"],
                management_job=row["management_job"],final_handoff_sha256=sha(path))
    operator=d/"final-service-owner.json"
    if operator.exists():
        if operator.is_symlink() or read(operator)!=signed:raise ValueError("different final service handoff")
    else:save(operator,signed)
    print(json.dumps(dict(receipt=str(path),sha256=signed["final_handoff_sha256"],owner_sha256=sha(operator))))


if __name__=="__main__":main()
