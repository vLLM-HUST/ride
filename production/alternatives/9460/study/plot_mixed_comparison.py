"""Compare paired reliability outcomes and the observed timing of each failure."""
import argparse
from collections import Counter
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from compare_mixed_reliability import compare, rows


def category(row):
    err=row.get("error") or ""
    if "409 Conflict" in err and "/programs/release" in err:return "Release HTTP 409"
    if "500 Internal Server Error" in err:return "HTTP 500"
    if "Missing output, usage or stream terminator" in err:return "Incomplete stream"
    return row["outcome"]


def draw(old,new,destination,versions=(".4",".6")):
    comparison=compare(old,new)
    trials=[rows(p/"mixed-run/traffic/programs.jsonl") for p in (old,new)]
    denominators={len(t) for t in trials}
    if len(denominators)!=1:raise ValueError("unequal scheduled arrivals")
    denominator,=denominators
    errors=[[r for r in t if r["outcome"]!="completed"] for t in trials]
    selected=sorted({category(r) for cases in errors for r in cases})
    colors=["#3A7890","#A3563D","#6F6091","#376E59","#696969"]
    symbols=["o","x","+","s","^"]
    plt.rcParams.update({"font.family":"sans-serif","font.sans-serif":["Helvetica","DejaVu Sans"],
                         "font.size":9,"svg.fonttype":"none","svg.hashsalt":"ride-mixed-v6-comparison"})
    fig=plt.figure(figsize=(10.8,5.9),layout="constrained")
    gs=fig.add_gridspec(2,2,height_ratios=(1.4,1),width_ratios=(1,1.05))
    counts=fig.add_subplot(gs[0,0])
    matrix=fig.add_subplot(gs[0,1])
    timeline=fig.add_subplot(gs[1,:])
    for i,(cases,label,col) in enumerate(zip(errors,versions,["#626979","#397887"])):
        histogram=Counter(category(r) for r in cases)
        x=[j+(i-.5)*.35 for j in range(len(selected))]
        bars=counts.bar(x,[histogram[n] for n in selected],width=.32,color=col,label=label)
        counts.bar_label(bars,padding=2,fontsize=9)
    counts.set_title(f"Failed tasks out of {denominator:,} arrivals per run",loc="left",fontweight="bold",fontsize=11)
    counts.set_ylabel("Tasks");counts.set_xticks(range(len(selected)),[name.replace(" stream","\nstream").replace(" HTTP","\nHTTP") for name in selected])
    counts.margins(y=.20);counts.legend(frameon=False,loc="upper right",title="Request Mod")
    task_pairs=Counter()
    for row in comparison["task_outcome_transitions"]:
        task_pairs[(row["previous"]=="completed",row["candidate"]=="completed")]+=row["count"]
    labels=[("Completed in both",task_pairs[True,True]),(f"Failed in {versions[0]} only",task_pairs[False,True]),
            (f"Failed in {versions[1]} only",task_pairs[True,False]),("Failed in both",task_pairs[False,False])]
    matrix.axis("off");matrix.set_title("Outcomes paired by frozen Program ID",loc="left",fontweight="bold",fontsize=11)
    for i,(label,n) in enumerate(labels):
        y=.84-i*.19
        matrix.text(.02,y,label,transform=matrix.transAxes,va="center",fontsize=11)
        matrix.text(.93,y,f"{n:,}",transform=matrix.transAxes,ha="right",va="center",fontsize=12,fontweight="bold")
        matrix.plot([.02,.94],[y-.085,y-.085],transform=matrix.transAxes,color="#D9DCE1",linewidth=.7)
    # Each failed task has its own terminal timestamp; slight vertical offsets distinguish simultaneous causes.
    for i,cases in enumerate(errors):
        for j,name in enumerate(selected):
            times=[r["terminal_at"]/60 for r in cases if category(r)==name]
            timeline.scatter(times,[i+(j-(len(selected)-1)/2)*.13]*len(times),c=colors[j%len(colors)],
                             marker=symbols[j%len(symbols)],s=35,linewidths=1.2,alpha=.95)
    timeline.set_yticks([0,1],versions);timeline.set_ylim(1.4,-.43)
    timeline.set_xlim(-.5,comparison["duration_seconds"]/60+.5)
    timeline.set_title("Terminal time of each failed task",loc="left",fontweight="bold",fontsize=11)
    timeline.set_xlabel("Minutes after start of the same frozen workload")
    handles=[Line2D([],[],color=colors[j%len(colors)],linestyle="none",marker=symbols[j%len(symbols)],label=n) for j,n in enumerate(selected)]
    timeline.legend(handles=handles,ncols=min(4,max(1,len(handles))),bbox_to_anchor=(.99,1.2),loc="upper right",frameon=False,fontsize=8)
    for axis in (counts,timeline):
        axis.spines[["top","right"]].set_visible(False);axis.set_axisbelow(True);axis.grid(alpha=.16)
    fig.savefig(destination,metadata={"Date":None});plt.close(fig)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("previous",type=Path);p.add_argument("candidate",type=Path);p.add_argument("output",type=Path)
    p.add_argument("--versions",nargs=2,metavar=("PREVIOUS","CANDIDATE"),default=(".4",".6"))
    a=p.parse_args();draw(a.previous,a.candidate,a.output,a.versions)
