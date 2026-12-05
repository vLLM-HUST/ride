"""Check the frozen protocol structure and raw .7 windows offline; never acquire devices."""
import argparse
from collections import Counter
from hashlib import sha256
from itertools import combinations
import json
import math
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
ALT = HERE.parents[1]
PRODUCTION = ALT.parents[1]
CAMPAIGN = ALT / "recovery/generation3/graph7"
PROTOCOL = PRODUCTION / "serving/protocol.json"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def lines(path):
    with path.open() as stream:
        return [json.loads(line) for line in stream]


def p95(data):
    return sorted(data)[math.ceil(.95*len(data))-1] if data else None


def assess_window(folder):
    meta = read(folder/"run.json")
    before = read(folder/"before.json")
    after = read(folder/"after.json")
    arrivals = lines(folder/"requests.jsonl")
    n = math.ceil(meta["rate"]*meta["arrival_seconds"])
    assert len(arrivals) == n and {r["index"] for r in arrivals} == set(range(n))
    for r in arrivals:
        assert r["request"] == f'prod-{meta["key"]}-{meta["seed"]}-{r["index"]}'
        assert r["offset"] == r["index"]/meta["rate"] and r["end"] >= r["offset"]
    outcomes = Counter(r["outcome"] for r in arrivals)
    assert set(outcomes) <= {"ok","error","window_expired"}
    ok = [r for r in arrivals if r["outcome"] == "ok"]
    assert all(r["prompt_tokens"]==512 and r["output_tokens"]==128 and r["dispatch"]<=r["first"]<=r["last"]<=r["end"] for r in ok)
    end = [r["end"]-r["offset"] for r in ok]
    timely = sum(v <= 5 for v in end)
    duration = meta["arrival_seconds"]+meta["drain_seconds"]
    placement = {r["replica_id"]:r["node_id"] for r in before["replicas"] if r["state"]=="RUNNING"}
    assert before["epoch"] == after["epoch"]
    assert placement == {r["replica_id"]:r["node_id"] for r in after["replicas"] if r["state"]=="RUNNING"}
    assert len(placement) == meta["replicas"]
    known = {r["request"]:r["outcome"] for r in arrivals}
    pattern = re.compile(" "+re.escape(meta["application"]+"_"+meta["deployment"])+r" (\S+) (\S+) -- CALL chat OK ")
    counts, nodes = Counter(), Counter()
    for server in read(folder/"replica-access.json")["servers"]:
        for raw in server["logs"]:
            hit = pattern.search(raw)
            if hit and hit[2] in known:
                assert placement[hit[1]] == server["node"]
                counts[hit[2]] += 1
                nodes[meta["physical_hosts"][server["node"]]] += 1
    resources = lines(folder/"resources.jsonl")
    intervals = [(a,b["unix"]-a["unix"]) for a,b in zip(resources,resources[1:])]
    assert len(resources)>1 and all(0<dt<=8 for _,dt in intervals)
    assert all(r["total"]==4 and r["accelerator"]=="NPU" and r["total"]-r["available"]==meta["replicas"] for r in resources)
    assert sum(dt for _,dt in intervals)>=duration-3
    return dict(key=meta["key"],seed=meta["seed"],rate=meta["rate"],outcomes=outcomes,scheduled=n,
                completed=len(ok),timely=timely,missing_native_calls=[r["request"] for r in ok if not counts[r["request"]]],
                duplicate_native_calls={k:v for k,v in counts.items() if v>1},node_calls=nodes,
                non_success_with_server_ok=Counter(known[k] for k in counts if known[k]!="ok"),
                npu_seconds=sum((a["total"]-a["available"])*dt for a,dt in intervals),
                goodput=timely/duration,sustainable=timely/n>=.99 and bool(ok) and p95(end)<=5,
                end_p95=p95(end),ttft_p95=p95([r["first"]-r["offset"] for r in ok]),
                tpot_p95=p95([(r["last"]-r["first"])/(r["output_tokens"]-1) for r in ok]))


def protocol_review():
    p = read(PROTOCOL)
    f = p["formal"]
    c = read(CAMPAIGN/"candidate-registration.json")
    assert c["formal_protocol_sha256"]==digest(PROTOCOL)
    assert f["arms"] == ["ray-default","ride-off","ride-noop","ride-request"]
    matrix=[]
    for repeat,seed in enumerate(f["seeds"]):
        rotation=f["arms"][repeat:]+f["arms"][:repeat]
        for width in f["replicas"]:
            for idx,m in enumerate(f["rate_grid_multipliers"]):
                for arm in rotation:
                    matrix.append((f"r{repeat}-n{width}-m{idx}-{arm}",arm,seed,m,width))
    stock=[row for row in matrix if row[1]=="ray-default"]
    assert len({r[0] for r in matrix})==len(matrix)==324 and len(stock)==81
    plan=CAMPAIGN/"frozen.json"
    seal=None
    if plan.is_file():
        manifest=read(plan)
        seal=digest(plan)
        assert manifest["protocol"]==digest(PROTOCOL)
        assert seal==read(CAMPAIGN/"freeze-receipt.json")["sha256"]
        assert [(r["key"],r["arm"],r["seed"],r["rate"],r["replicas"]) for r in manifest["jobs"]]==[
            (key,arm,seed,manifest["base_rate"]*m,width) for key,arm,seed,m,width in matrix]
    rt=f["arrival_seconds"]+f["drain_seconds"]
    return dict(protocol=digest(PROTOCOL),formal_seal=seal,primary_windows=len(matrix),stock_windows_per_mode=len(stock),
                fixed_window_seconds=rt,minimum_measurement_hours=(len(matrix)+2*len(stock))*rt/3600,
                primary_arm_orders=[f["arms"][i:]+f["arms"][:i] for i,_ in enumerate(f["seeds"])],
                stock_orders=["all 81 tuned 0","all 81 default 1"],example_prompt_seed_overlap_at_144=[
                    len(set(range(a,a+144))&set(range(b,b+144))) for a,b in combinations(f["seeds"],2)])


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--window",type=Path)
    opt=parser.parse_args()
    print(json.dumps(assess_window(opt.window) if opt.window else protocol_review(),indent=2))
