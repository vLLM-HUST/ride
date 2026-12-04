"""Independently join a start, retry and direct Dashboard readbacks without contacting the deployment."""
import argparse
import json
from pathlib import Path


def audit(root, prefix):
    read=lambda name:json.loads((root/(name+".json")).read_bytes())
    first=read(prefix+"-start")
    retry=read(prefix+"-retry")
    current=read(prefix+"-status")
    api=read("placement-"+prefix)
    ids=[first["management_job"],first["observer_job"]]
    for row in (first,retry,current):
        for k in ("management_job","observer_job","runtime","private_generation","workspace"):
            if row[k]!=first[k]:raise ValueError("lifecycle identity drift: "+k)
        if row["unauthorized_write"]!=403 or row["observer"]["role"]!="runtime-observer" or not row["observation"]["capabilities"]["conditional_start"]:
            raise ValueError("missing authentication or real published capabilities")
        if row["managed_models"]!=[]:raise ValueError("observation-only qualification unexpectedly owns a model")
    for address,version,expected in [("http://127.0.0.1:18675","2.60.0",200),("http://127.0.0.1:8265","2.48.0",404)]:
        server=api[address]
        if server["version"]["ray_version"]!=version:raise ValueError("invalid dashboard")
        for job in ids:
            data=server["jobs"][job]
            if data["http"]!=expected or (expected==200 and (data["submission_id"]!=job or data["status"]!="RUNNING")):
                raise ValueError("wrong job placement")
    return dict(generation=first["private_generation"],local_runtime=first["runtime"],owned_jobs=ids,
                same_jobs_after_retry=True,official_kinds=first["installed_mod_kinds"],owned_models=[],
                ops_evidence="software and actual private Job management; no inference or resource performance claim")


if __name__=="__main__":
    cli=argparse.ArgumentParser()
    cli.add_argument("evidence",type=Path);cli.add_argument("--prefix",default="private")
    args=cli.parse_args();print(json.dumps(audit(args.evidence,args.prefix),indent=2))
