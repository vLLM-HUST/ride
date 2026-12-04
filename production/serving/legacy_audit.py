"""Independent review of the historical single-ingress result and high-load streaming tail."""
import json
from pathlib import Path
from statistics import median
from audit import access_counts
from measure import HERE, p95, records, read

root=HERE.parents[1]/"acceptance/framework-v01"
events=records(root/"framework05/events.jsonl")
scale,=[r["readback"] for r in events if r["event"]=="capacity" and r["readback"]["ready"]==4]
ready={r["replica_id"]:r for r in scale["replicas"]}
servers=read(root/"framework05/replica-access.json")["servers"]
head={r["request"] for r in events if r["event"]=="chat" and r["request"].startswith("four-")}
distribution,=[r for r in events if r["event"]=="distribution"]
edge={r["request"] for client in distribution["clients"] for r in client["responses"]}
assert len(head)==32 and len(edge)==16
join=lambda ids:access_counts(servers,scale["application"],scale["deployment"],ids,ready)
paired=[]
for host in ("tm1","tm2","tm4"):
    types={}
    for arm in ("ray-default","model"):
        rows=records(root/f"mb0-framework-{host}"/arm/"high-stream/requests.jsonl")
        assert len(rows)==12 and all(r["outcome"]=="ok" for r in rows)
        types[arm]=dict(total=len(rows),e2e=p95([r["end"]-r["offset"] for r in rows]),
                        ttft=p95([r["first"]-r["offset"] for r in rows]),
                        after_first_to_end_per_token=p95([(r["end"]-r["first"])/(r["usage"]["completion_tokens"]-1) for r in rows]))
    paired.append(dict(host=host,arms=types,e2e_change_pct=100*(types["model"]["e2e"]/types["ray-default"]["e2e"]-1)))
print(json.dumps(dict(source="framework05 + three original high-stream request logs per arm",
                      head=join(head),node_clients=join(edge),paired=paired,
                      median_e2e_change_pct=median(r["e2e_change_pct"] for r in paired),
                      timing_limit="Historical rows lack the timestamp of last content; after_first_to_end also includes trailer and client work."),indent=2))
