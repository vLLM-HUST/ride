"""Plot every ordinary-chat latency from both frozen-trace experiments."""
import json
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt

root=Path(__file__).resolve().parent
previous=root.parent/"runs/v01-four-9455"
fig,axes=plt.subplots(1,2,figsize=(9.2,3.8),sharex=True,sharey=True,layout="constrained")
for ax,directory,prefix,label in zip(axes,(previous,root),("mb0-formal-","mb0-framework-"),("Original readiness","Verified replica readiness")):
    for arm,legend,color in (("native","Native vLLM","#4d6675"),("ray-default","Ray Serve","#b55328"),("model","RIDE, all Mods off","#007a6a")):
        latency=[];arrivals=0
        for host in ("tm1","tm2","tm4"):
            paths=sorted((directory/(prefix+host)/arm).glob("*/requests.jsonl"))
            if len(paths)!=4:raise ValueError("Expected four trace variants per arm")
            for path in paths:
                for record in map(json.loads,path.read_text().splitlines()):
                    arrivals+=1
                    if record["outcome"]=="ok":
                        latency.append(record["end"]-record["dispatch"])
        assert arrivals==144
        values=sorted(latency)
        ax.step(values,[i/arrivals for i in range(1,len(values)+1)],where="post",label=f"{legend} ({len(values)}/{arrivals})",color=color)
    ax.axvline(30,ls="--",lw=.8,color="#777")
    ax.set(xscale="log", xlim=(.5,60),ylim=(0,1.03),title=label,xlabel="Dispatch to completion (s)")
    ax.set_xticks([1,2,5,10,30,60],labels=["1","2","5","10","30","60"])
    ax.grid(alpha=.2)
axes[0].set_ylabel("Fraction of all arrivals completed")
axes[1].legend(loc="lower right",fontsize=8)
fig.savefig(root/"mb0-latency.png",dpi=160)
