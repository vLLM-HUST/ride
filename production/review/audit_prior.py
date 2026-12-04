"""Reconcile original bytes from framework05 without importing the historical verifier."""
import hashlib
import json
import re
from collections import Counter
from pathlib import Path
from statistics import median

review=Path(__file__).resolve().parent
root=review.parents[1]/"acceptance/framework-v01"


def scan():
    folder=root/"framework05"
    inputs=[folder/name for name in ("events.jsonl","replica-access.json","independent-readback.json","gpu-inventory.json","job.json")]
    events=[json.loads(l) for l in inputs[0].read_text().splitlines()]
    def of(name):
        return [r for r in events if r["event"]==name]
    caps=of("capacity")
    assert [r["readback"]["ready"] for r in caps]==[2,4,1]
    replicas={r["replica_id"]:r["node_ip"] for r in caps[1]["readback"]["replicas"] if r["state"]=="RUNNING"}
    assert len(set(replicas.values()))==4
    requests={}
    for node in json.loads(inputs[1].read_text())["servers"]:
        for line in node["logs"]:
            match=re.search(r"(\S+) (\w+) ((?:four|edge)-[\d-]+) -- POST (\S+) 200 ([.\d]+)ms",line)
            assert match and match[1].endswith("_LLMServer:qwen") and replicas[match[2]]==node["node"]
            key=match[3]
            assert key not in requests
            requests[key]=match[2]
    assert set(requests)=={f"four-{i}" for i in range(32)}|{f"edge-{n}-{i}" for n in range(4) for i in range(4)}
    head=Counter(rep for rid,rep in requests.items() if rid.startswith("four"))
    edge=Counter(rep for rid,rep in requests.items() if rid.startswith("edge"))
    cache=[]
    for sample in of("cache_sample"):
        hit="vllm:prefix_cache_hits_total";query="vllm:prefix_cache_queries_total"
        assert sample["after"][query]>sample["before"].get(query,0)
        cache.append(sample["after"].get(hit,0)-sample["before"].get(hit,0))
    assert cache[1:]==[352,0,352]
    held,=[r for r in of("chat") if r["request"]=="held-0"]
    queued,=of("queued");action,=of("admission")
    assert held["start"]<=queued["unix"]<=action["unix"]<=held["end"] and held["usage"]["completion_tokens"]>0
    turns=[r for r in of("chat") if str(r["program"]).startswith("soak-")]
    programs=Counter(r["program"] for r in turns)
    assert len(programs)==75 and set(programs.values())=={3} and len({r["request"] for r in turns})==225
    start=min(r["start"] for r in turns);end=max(r["end"] for r in turns)
    during=[r["event"] for r in events if start<=r["unix"]<=end and r["event"] in ("reset","capacity","mod_exit")]
    assert not during
    for r in of("mod_exit"):
        assert any(c["request"]=="after-"+r["resource"] and c["start"]>=r["unix"] and c["usage"]["completion_tokens"]>0 for c in of("chat"))
    readback=json.loads(inputs[2].read_text())["resources"]
    assert all(x["ready"] and x["job_status"]=="RUNNING" for x in readback.values()) and len(readback)==4
    assert of("removed")[0]["apps"]==[] and of("removed")[0]["available"]==4
    assert json.loads(inputs[4].read_text())["status"]=="SUCCEEDED"
    raw=sorted(root.glob('mb0-framework-tm*/*/*/requests.jsonl'))
    inputs+=raw
    latencies={}
    for path in raw:
        entries=[json.loads(l) for l in path.read_text().splitlines()]
        assert len(entries)==len({r["id"] for r in entries})==12 and all(r["outcome"]=="ok" and r["usage"]["completion_tokens"]==128 for r in entries)
        latencies[(path.parts[-4],path.parts[-3],path.parts[-2])]=max(r["end"]-r["offset"] for r in entries)
    assert len(latencies)==36
    change={}
    for variant in ["low-stream","low-full","high-stream","high-full"]:
        hosts=sorted({k[0] for k in latencies})
        paired=[100*(latencies[host,"model",variant]/latencies[host,"ray-default",variant]-1) for host in hosts]
        change[variant]={"paired_pct":paired,"median_pct":median(paired)}
    return dict(source="framework05 and mb0-framework-tm{1,2,4}",application=caps[1]["readback"]["application"],
                capacity=[1,2,4,1],head_requests_by_replica=head,distributed_requests_by_replica=edge,
                held_output_tokens=held["usage"]["completion_tokens"],kv_engine_hits=cache,soak_turns=len(turns),soak_span=end-start,
                actions_during_soak=during,ordinary_chat_arrivals=36*12,ordinary_chat_p95_vs_ray=change,
                source_sha256={str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest() for p in inputs})


if __name__=="__main__":
    print(json.dumps(scan(),indent=2))
