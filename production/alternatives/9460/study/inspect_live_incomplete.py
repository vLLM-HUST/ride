"""Correlate completed HTTP/SSE records with the live Request Job and its read-only SQLite counter."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import sqlite3
import urllib.parse
import urllib.request


def inspect(root,expected_job):
    cfg=json.loads((root/"operator.json").read_bytes())
    owned=cfg["controller_jobs"]["request"]
    if cfg["model_job"]!=expected_job or urllib.parse.urlsplit(cfg["request_endpoint"]).hostname!="127.0.0.1":
        raise ValueError("unexpected finite study or Request endpoint")
    opened=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opened.open(cfg["request_endpoint"]+"/identity",timeout=5) as res:identity=json.load(res)
    with opened.open(cfg["request_endpoint"]+"/status",timeout=5) as res:status=json.load(res)
    if identity["id"]!=owned["id"] or identity["configuration_sha256"]!=owned["configuration_sha256"]:
        raise ValueError("different Request controller or configuration")
    config=json.loads(Path(owned["spec"]["configuration"]).read_bytes())
    db=Path(config["state_file"])
    if db.parent.resolve()!=(root/"fixture").resolve() or not db.is_file():raise ValueError("wrong journal")
    with sqlite3.connect(db.resolve().as_uri()+"?mode=ro",uri=True) as conn:
        stored,=[v for r, in conn.execute("select value from metadata") if r.startswith("{") and "unknown_requests" in (v:=json.loads(r))]
    raw=[json.loads(s) for s in (root/"mixed-run/traffic/requests.jsonl").read_text().splitlines()]
    interrupted=[{k:r[k] for k in ("program_id","round","request_id","response_request_id","response_id","first_token","last_token","http_status",
                 "finish_reason","saw_done","saw_usage","outcome")} for r in raw if r["outcome"]!="ok" and r["first_token"] is not None]
    return dict(utc=datetime.now(timezone.utc).isoformat(),model_job=expected_job,application=cfg["application"],
                controller=identity["id"],controller_job=owned["job_id"],source=identity["source_sha256"]["requests.py"],
                persisted_unknown=stored["unknown_requests"],public_unknown=status["unknown_requests"],
                persisted_inflight=stored["inflight"],public_inflight=status["active_requests"],
                observed_requests=len(raw),interrupted=interrupted)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("root",type=Path);p.add_argument("model_job")
    a=p.parse_args();print(json.dumps(inspect(a.root,a.model_job),indent=2))
