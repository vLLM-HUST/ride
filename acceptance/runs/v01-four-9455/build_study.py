"""Freeze the subset comparison and materialize every trace before job submission."""
from pathlib import Path
import hashlib,json,subprocess,sys
d=Path(__file__).resolve().parent
root=d.parents[2]
seeds=[120401,120402,120403]
orders=[["native","ray-default","model","controller"],["controller","model","ray-default","native"],["model","native","controller","ray-default"]]
manifest=dict(scope="Independent one-A6000 pairs, supplemental MB1 subset, no release claim",hardware=["tm1","tm2","tm4"],phase="paired-substudy",source_calibration="calibration-a4",model="Qwen2.5-0.5B-Instruct",context=1024,blocks=96,usable_tokens=1520,act=[0,.25,1],rounds=3,prompt=384,growth=64,output=32,rate=8,seeds=seeds,order=orders,arrival=5,drain=180,deadline=45,baseline="native vLLM; Ray default OpenAiIngress; installed RIDE LLMServer provider without policy; same provider with upstream admission",cache="fresh engine per arm; count=4 measured first and count=12 second; use disjoint program traces and report cache initial state separately for the second window",measure=["all arrivals","goodput","TTFT P95","makespan","usage","cache and preemption deltas if exposed"],trace_hashes={})
for seed in seeds:
    for count in [4,12]:
        p=d/f"trace-{seed}-{count}.jsonl"
        subprocess.run([sys.executable,str(root/"benchmarks/v01/programs.py"),"trace","--trace",str(p),"--seed",str(seed+count),"--count",str(count),"--rate","8","--rounds","3","--prompt","384","--growth","64","--output","32","--act","0",".25","1"],check=True)
        assert max(json.loads(l)["offset"] for l in p.read_text().splitlines())<5
        manifest["trace_hashes"][p.name]=hashlib.sha256(p.read_bytes()).hexdigest()
(d/"study-frozen.json").write_text(json.dumps(manifest,indent=2)+"\n")
