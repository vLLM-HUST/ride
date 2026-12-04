"""Read back a completed plugin uninstall from the same management Python environment."""
import argparse
import json
from importlib.metadata import PackageNotFoundError, distribution, entry_points
from pathlib import Path
from urllib.request import Request, urlopen

from ride.sdk import RideClient


def verify(api, workflow):
    rows=[json.loads(line) for line in (workflow/"events.jsonl").read_text().splitlines()]
    stops=[r for r in rows if r["event"]=="stop"]
    chats=[r for r in rows if r["event"]=="chat"]
    if len(stops)!=2 or any(r["terminal"]!="STOPPED" for r in stops) or len(chats)!=2:
        raise ValueError("The install and directed stop acceptance must finish first")
    config=json.loads((workflow/"config.json").read_text())
    if entry_points(group="ride.controllers",name="readiness-history"):
        raise ValueError("Management Python still discovers the plugin")
    try:
        distribution("ride-readiness-history-mod")
    except PackageNotFoundError:
        pass
    else:
        raise ValueError("Distribution remains installed in this interpreter")
    resource=api.controllers.describe(config["id"])
    if resource["job_id"]!=stops[-1]["job"] or resource["job_status"]!="STOPPED" or resource["ready"]:
        raise ValueError("Unexpected removed Mod identity or state")
    status=api.status()
    model=api.models.describe(config["model_service"])
    if not model["ready"] or model["job_id"]!=chats[-1]["job"]:
        raise ValueError("Owned model state changed after uninstall")
    body={"model":chats[-1]["model"],"messages":[{"role":"user","content":"Name a planet."}],"max_tokens":16}
    req=Request(model["endpoint"].rstrip("/")+"/v1/chat/completions",
                data=json.dumps(body).encode(),headers={"Content-Type":"application/json"})
    with urlopen(req,timeout=None) as r:
        generation=json.load(r)
    if not generation["choices"][0]["message"]["content"] or generation["usage"]["completion_tokens"]<1:
        raise ValueError("Model did not complete a request after physical uninstall")
    return {"entry_points":[],"controller":resource,"runtime_run_id":status["run_id"],
            "model_job":model["job_id"],"generation":generation}


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("workflow",type=Path)
    parser.add_argument("--management",required=True)
    parser.add_argument("--reader-token-file",type=Path)
    args=parser.parse_args()
    api=RideClient(args.management,timeout=10,token=args.reader_token_file.read_text().strip() if args.reader_token_file else None)
    result=verify(api,args.workflow)
    output=args.workflow/"uninstall-readback.json"
    output.write_text(json.dumps(result,indent=2)+"\n")
    print(output)
