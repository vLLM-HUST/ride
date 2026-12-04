"""Plot actual generation, actions and failed tasks on the frozen load window's clock."""
import argparse
from collections import Counter
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator


def lines(file):
    return [json.loads(line) for line in file.read_text().splitlines()]


def draw(root, output):
    traffic = root / "mixed-run/traffic"
    start = json.loads((traffic / "run.json").read_bytes())["started_unix"]
    requests = lines(traffic / "requests.jsonl")
    effects = lines(root / "mixed-run/effects.jsonl")
    tasks = lines(traffic / "programs.jsonl")
    failed = [t for t in tasks if t["outcome"] != "completed"]
    names = {"request.hold_and_release": "Admission release", "capacity.up": "Scale up",
             "kv.reset": "KV reset", "mod.restart": "Controller restart", "replica.replace": "Replica replacement",
             "capacity.down": "Scale down"}
    bins = Counter(int(r["last_token"] // 60) for r in requests if r["outcome"] == "ok" and r["output_tokens"] > 0)
    kind = {"release": [], "chat": [], "incomplete": [], "other": []}
    for t in failed:
        message = t["error"] or ""
        key = ("release" if "409 Conflict" in message and "/programs/release" in message else
               "chat" if t["kind"] == "chat" and "500 Internal Server Error" in message else
               "incomplete" if "Missing output, usage or stream terminator" in message else "other")
        kind[key].append(t["terminal_at"] / 60)

    plt.rcParams.update({"font.family": "sans-serif", "font.sans-serif": ["Helvetica", "DejaVu Sans"],
                         "font.size": 9, "svg.fonttype": "none", "svg.hashsalt": "ride-v01-mixed"})
    fig, (flow, control, errors) = plt.subplots(3, 1, figsize=(9.6, 5.4), sharex=True, height_ratios=(2, 2, 1.5),
                                               layout="constrained")
    flow.stairs([bins[m] for m in range(max(bins)+1)], range(max(bins)+2), fill=True, color="#39718A", alpha=.9)
    flow.set_ylabel("Successful\ngenerations/min")
    flow.set_title(f"{sum(bins.values()):,} successful generations from {len(requests):,} recorded requests",
                   loc="left", fontweight="bold", fontsize=11)
    flow.yaxis.set_major_locator(MaxNLocator(4, integer=True))
    for axis in (flow, control, errors):
        axis.spines[["top", "right"]].set_visible(False)
        axis.grid(axis="x", alpha=.18)
        axis.set_axisbelow(True)
    for i,e in enumerate(effects):
        a,b = ((e[key]-start)/60 for key in ("start","end"))
        control.plot([a,b],[i,i],lw=4,solid_capstyle="round",color="#48485D")
        control.plot([a],[i],"|",ms=7,color="#29293C")
    control.set_yticks(range(len(effects)), [names[e["operation"]] for e in effects])
    control.invert_yaxis()
    control.set_title("Control action intervals", loc="left", fontsize=10, fontweight="bold")
    definitions = [("release","Program release HTTP 409","#AE632F","|"), ("chat","Chat HTTP 500","#A63D53","x"),
                   ("incomplete","Incomplete model stream","#805F94","+"), ("other","Other failure","#494949","o")]
    groups = [d for d in definitions if kind[d[0]]]
    for i,(key,label,color,marker) in enumerate(groups):
        errors.scatter(kind[key],[i]*len(kind[key]),c=color,marker=marker,s=40,linewidths=1.4)
    errors.set_yticks(range(len(groups)),[f"{label} ({len(kind[key])})" for key,label,_,_ in groups])
    errors.set_ylim(len(groups)-.5,-.5)
    errors.set_title(f"Terminal time of {len(failed)} failed tasks among {len(tasks):,} arrivals",loc="left",
                     fontweight="bold",fontsize=10)
    errors.set_xlabel("Minutes after workload start")
    errors.set_xlim(-.4, max(max(bins)+1,60)+.4)
    errors.set_xticks(range(0,max(bins)+1,5))
    fig.savefig(output,metadata={"Date": None})
    plt.close(fig)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study",type=Path)
    parser.add_argument("output",type=Path)
    args=parser.parse_args()
    draw(args.study,args.output)
