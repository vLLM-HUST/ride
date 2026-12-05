"""Independent readback of the four completed reference windows; does not use audit.py."""
from collections import Counter
import hashlib
import itertools
import json
import math
from pathlib import Path
import re

DIR=Path(__file__).resolve().parent
GRAPH=DIR.parents[1]/"recovery/generation3/graph6"
PROD=DIR.parents[3]
def read(path):return json.loads(path.read_bytes())
def rows(path):return list(map(json.loads,path.read_bytes().splitlines()))
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def p95(values):return sorted(values)[math.ceil(.95*len(values))-1]


def audit():
    frozen=read(GRAPH/"frozen.json")
    capture=read(DIR/"runtime.json"); protocol=read(PROD/"serving/protocol.json")["formal"]
    assert capture["frozen_sha256"]==sha(GRAPH/"frozen.json")==read(GRAPH/"freeze-receipt.json")["sha256"]
    windows={}
    signatures={}
    for item in frozen["jobs"][:4]:
        key=item["key"];arm=item["arm"]
        folder=GRAPH/"window-originals/primary"/key
        run=read(folder/"run.json");before=read(folder/"before.json");after=read(folder/"after.json")
        observations=capture["windows"][key]
        assert all(run[k]==v for k,v in item.items()) and run["endpoint"]==observations["arm"]["endpoint"]
        requests=sorted(rows(folder/"requests.jsonl"),key=lambda r:r["index"])
        assert [r["index"] for r in requests]==list(range(144))
        assert all(r["request"]==f'prod-{key}-{item["seed"]}-{i}' and r["offset"]==i/item["rate"] for i,r in enumerate(requests))
        assert all(r["outcome"]=="ok" and r["prompt_tokens"]==512 and r["output_tokens"]==128 for r in requests)
        signatures[arm]=[r["output_sha256"] for r in requests]
        modtypes=[x["type"] for x in observations.get("runtime",{}).get("mods",[])]
        assert modtypes=={"ray-default":[],"ride-request":["request-throttling-managed"],"ride-off":[],"ride-noop":["serve-kv"]}[arm]
        if arm=="ride-request":
            assert observations["http_access_200_count"]==len(requests) and observations["activate"]["result"]["activated"]
            mod=observations["runtime"]["mods"][0]
            assert mod["ready"] and mod["endpoint"]==run["endpoint"] and observations["health"]["backend"]!=run["endpoint"]
        assert before["epoch"]==after["epoch"] and before["replicas"]==after["replicas"]
        replica,=before["replicas"]; ids={r["request"] for r in requests}
        sources=read(folder/"replica-access.json")["servers"]; joined={}
        for source in sources:
            for line in source["logs"]:
                match=re.search(re.escape(run["application"]+"_"+run["deployment"])+r" (\S+) (\S+) -- CALL chat OK",line)
                if match and match[2] in ids:
                    assert match[1]==replica["replica_id"] and source["node"]==replica["node_id"]
                    joined[match[2]]=match[1]
        if arm=="ride-request":
            assert not joined, "Request arm unexpectedly recovered complete trace IDs; inspect newer evidence"
        else:
            assert set(joined)==ids
        resource=rows(folder/"resources.jsonl")
        dt=[b["unix"]-a["unix"] for a,b in zip(resource,resource[1:])]
        assert all(0<t<=8 for t in dt) and all(r["total"]==4 and r["available"]==3 for r in resource)
        lat=[r["end"]-r["offset"] for r in requests]
        ontime=sum(t<=protocol["request_deadline_s"] for t in lat)
        windows[arm]=dict(key=key,offer=item["rate"],seed=item["seed"],endpoint=run["endpoint"],model_job=observations["arm"]["model_job"],
            runtime=observations["arm"]["runtime_id"],mod_types=modtypes,model_actor=replica["actor_id"],replica=replica["replica_id"],
            physical_host=run["physical_hosts"][replica["node_id"]],request_routes=dict(Counter(joined.values())),scheduled=len(requests),
            on_time=ontime,goodput=ontime/(item["arrival_seconds"]+item["drain_seconds"]),p95_s=p95(lat),
            ttft_p95_s=p95([r["first"]-r["offset"] for r in requests]),tpot_p95_s=p95([(r["last"]-r["first"])/(r["output_tokens"]-1) for r in requests]),
            allocated_npu_s=sum(dt),sampling_intervals=len(dt),max_interval_s=max(dt),mod_http_successes=observations.get("http_access_200_count"),
            raw_sha256={f.name:sha(f) for f in folder.glob("*") if f.is_file()})
    ranges=[set(range(seed,seed+144)) for seed in protocol["seeds"]]
    return dict(freeze=capture["frozen_sha256"],total_windows=len(frozen["jobs"]),reviewed=len(windows),windows=windows,
        prompt_rng_shared_per_low_load_pair=[len(a&b) for a,b in itertools.combinations(ranges,2)],
        outputs_equal_native_by_index={k:sum(a==b for a,b in zip(h,signatures["ray-default"])) for k,h in signatures.items()})
if __name__=="__main__": print(json.dumps(audit(),indent=2))
