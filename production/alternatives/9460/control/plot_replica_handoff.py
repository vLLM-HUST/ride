"""Plot measured request TTFT and independent worker availability around cross-host handoff."""
import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import ScalarFormatter


def load(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def figure(source, output):
    requests=load(source/"requests.jsonl")
    physical=load(source/"telemetry.jsonl")
    ms=lambda row:1000*(row["first_token"]-row["scheduled"])
    coverage=json.loads((source/"coverage.json").read_text())
    edges=coverage["one_fresh_worker_offsets"]
    left,right=min(edges)-7,max(edges)+7
    success=[r for r in requests if r["outcome"]=="ok"]
    if len(requests)!=len({r["index"] for r in requests}) or not success:
        raise ValueError("incomplete or ambiguous request ledger")
    plt.rcParams.update({"font.family":"sans-serif","font.sans-serif":["Arial","Helvetica","DejaVu Sans"],
                         "svg.fonttype":"none","axes.spines.top":False,"axes.spines.right":False,
                         "font.size":11,"axes.labelsize":11,"axes.titlesize":13})
    fig,(latency,state)=plt.subplots(2,1,figsize=(8.5,5.9),gridspec_kw={"height_ratios":[1.6,1]},layout="constrained")
    for arm,label,marker,color in (("native","Native Ray Serve","o","#646A74"),("request","RIDE Request Mod","^","#195E9D")):
        group=[r for r in success if r["arm"]==arm]
        latency.scatter([r["scheduled"] for r in group],[ms(r) for r in group],label=label,marker=marker,color=color,s=23,alpha=.9)
    latency.set_yscale("log")
    latency.set_yticks([100,250,500,1000,2500,5000],["100","250","500","1,000","2,500","5,000"])
    latency.axvspan(min(edges),max(edges),color="#F8D68D",alpha=.55,zorder=0)
    latency.set(title=f"A   Time to first token for {len(success)} / {len(requests)} completed requests",
                xlabel="Scheduled Chat arrival (s)",ylabel="TTFT (ms, log scale)")
    latency.legend(loc="upper left",ncol=2,frameon=False)
    near=[r for r in physical if left<=r["offset"]<=right and "physical" in r and "routing" in r]
    x=[r["offset"] for r in near]
    def fresh_count(row):
        return sum(len(w["values"])==4 and -2<=row["unix"]-w["values"].get("ray_ride_vllm_sampled_at_seconds",0)<=30
                   for w in row["physical"]["workers"])
    state.step(x,[len(r["physical"]["workers"]) for r in near],where="mid",label="Ready replicas",color="#444",linewidth=2)
    state.step(x,[fresh_count(r) for r in near],where="mid",label="With fresh engine metrics",linestyle="--",color="#2B887D",linewidth=2)
    state.plot(x,[r["routing"]["waiting_for_replica_metrics"] for r in near],marker="o",linestyle="none",
               markersize=4,label="Queued Chat requests",color="#195E9D")
    state.axvspan(min(edges),max(edges),color="#F8D68D",alpha=.55,zorder=0)
    state.set(xlim=(left,right),ylim=(-.15,2.5),yticks=[0,1,2],xlabel="Elapsed time during scale-up (s)",ylabel="Count",
              title="B   Ready replicas, fresh engine samples and requests waiting for telemetry")
    state.legend(loc="upper center",ncol=3,frameon=False,fontsize=9)
    for ax in (latency,state):
        ax.grid(axis="y",alpha=.17)
        ax.set_axisbelow(True)
    output.parent.mkdir(parents=True,exist_ok=True)
    fig.savefig(output,dpi=180)
    plt.close(fig)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source",type=Path)
    parser.add_argument("output",type=Path)
    args=parser.parse_args()
    figure(args.source,args.output)
