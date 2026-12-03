"""Recalculate MB0 latency, SLO goodput and token accounting from frozen records."""
import hashlib,json,math
from statistics import median
from audit_9455 import D,read,rows
from verify_v01 import require

def percentile(values):
    return sorted(values)[math.ceil(.95*len(values))-1] if values else None

def audit_mb0():
    batches=[]
    for host in ("tm1","tm2","tm4"):
        name="mb0-formal-"+host
        frozen=read(D/(name+".json"))
        for arm in frozen["arms"]:
            for variant,cfg in frozen["traces"].items():
                base=D/name/arm/variant
                run=read(base/"run.json")
                raw=rows(base/"requests.jsonl")
                require(run["config"]==cfg and run["trace_sha256"]==hashlib.sha256(json.dumps(cfg,indent=2).encode()).hexdigest(),"frozen request settings")
                expected={f'mb0-{cfg["seed"]}-{i}':v for i,v in enumerate(cfg["offsets"])}
                require({r["id"]:r["offset"] for r in raw}==expected and len(raw)==len(expected),"arrival reconciliation")
                good=[r for r in raw if r["outcome"]=="ok"]
                require(all(r["usage"]["prompt_tokens"]==512 and r["usage"]["completion_tokens"]==128 and r["output_sha256"] for r in good),"token counts")
                all_times=[r["end"]-r["offset"] for r in good]
                ttft=[r["first"]-r["offset"] for r in good if r["first"] is not None]
                ontime=sum(t<=cfg["deadline"] for t in all_times)
                batches.append(dict(host=host,arm=arm,variant=variant,offered_rate=cfg["rate"],total=len(raw),completed=len(good),failed=len(raw)-len(good),on_time=ontime,goodput=ontime/cfg["window"],end_p95=percentile(all_times),ttft_p95=percentile(ttft),first_to_stream_end_per_token_p95=percentile([(r["end"]-r["first"])/127 for r in good if r["first"] is not None]),source=f"{name}/{arm}/{variant}/requests.jsonl"))
    paired={}
    for v in ("low-stream","low-full","high-stream","high-full"):
        pairs=[]
        for h in ("tm1","tm2","tm4"):
            def arm(a):return next(r for r in batches if r["host"]==h and r["variant"]==v and r["arm"]==a)
            direct,ride=arm("ray-default"),arm("model")
            pairs.append(dict(host=h,latency_change_pct=100*(ride["end_p95"]/direct["end_p95"]-1),goodput_change_pct=100*(ride["goodput"]/direct["goodput"]-1)))
        paired[v]=dict(pairs=pairs,median_latency_change_pct=median(p["latency_change_pct"] for p in pairs),median_goodput_change_pct=median(p["goodput_change_pct"] for p in pairs))
    return dict(batches=batches,paired=paired)
if __name__=="__main__":
    result=audit_mb0()
    (D/"mb0-audit.json").write_text(json.dumps(result,indent=2))
    print(json.dumps(result["paired"],indent=2))
