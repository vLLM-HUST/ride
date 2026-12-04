import json, random, hashlib
from pathlib import Path
d=Path(__file__).resolve().parent
plan=dict(scope="two A6000; two-burst synthetic three-turn Program; request-level drain only",arrival=36,drain=34,deadline=30,calibration_seed=82200,seeds=[82211,82212,82213],orders=[["fixed1","native","ride","fixed2"],["ride","fixed2","fixed1","native"],["native","fixed1","fixed2","ride"]],calibration_grid=[[t,down] for t in (1,4,8) for down in (5,20)],selection="maximize on-time count, then minimize reserved GPU seconds, then minimize program P95",slo_denominator_seconds=70,mod=dict(target=4,up_delay=0,down_delay=15),trace_hashes={})
for seed in [plan["calibration_seed"],*plan["seeds"]]:
    r=random.Random(seed)
    rows=[dict(kind="program",rewrite_prefix=False,program_id=f"p{seed}-{i}",offset=(0 if i<12 else 30)+(i%12)*.25,rounds=3,initial=256,growth=64,output=96,seed=r.getrandbits(64),act=[r.choice([1,3,6]) for _ in range(2)]) for i in range(24)]
    data="".join(json.dumps(x)+"\n" for x in rows)
    (d/f"trace-{seed}.jsonl").write_text(data)
    plan["trace_hashes"][str(seed)]=hashlib.sha256(data.encode()).hexdigest()
(d/"bench-plan.json").write_text(json.dumps(plan,indent=2))
