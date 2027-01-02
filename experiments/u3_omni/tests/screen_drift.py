"""Single trace diagnostic. No generated outputs, no latency estimate."""
import json,statistics as st
from pathlib import Path

def rank(x):
    # Midrank, including ties.
    return [sum(v<a for v in x)+(x.count(a)+1)/2 for a in x]

def screen(d):
    assert len(d)==2 and all(len(b)==36 and all(len(l)==64 and l[0] is None for l in b) for b in d)
    # Target is the same for all probes. Keep layers 0..3 out of it.
    drift=[[max(b[l][t] for b in d) for l in range(36)] for t in range(1,64)]
    y=[st.mean(v[4:35]) for v in drift]
    out={}
    for name,offset,n in [('first',0,1),('two',0,2),('four',0,4),('previous',1,31),('late_first',0,0)]:
        xs=[st.mean(v[4:35]) if offset else st.mean(v[:n]) if n else -t for t,v in enumerate(drift)]
        x=xs[:-1] if offset else xs
        target=y[offset:]
        # Shared t=2..63. No thresholds trained against model quality.
        if not offset:x,target=x[1:],target[1:]
        def low(a):return set(sorted(range(len(a)),key=a.__getitem__)[:15])
        dx=[b-a for a,b in zip(x,x[1:])]
        dy=[b-a for a,b in zip(target,target[1:])]
        out[name]={'n':len(x),'rho':st.correlation(rank(x),rank(target)),
                   'low15_overlap':len(low(x)&low(target)),
                   'diff_rho':st.correlation(rank(dx),rank(dy)) if len(set(dx))>1 else None}
    return out

if __name__=='__main__':
    print(json.dumps(screen(json.loads(Path(__file__).with_name('calibration_drift.json').read_text())),indent=2))
