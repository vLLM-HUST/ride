"""Freeze all paired load points before any formal request."""
import hashlib,json
from pathlib import Path
from itertools import product
d=Path(__file__).resolve().parent
capacity=json.loads((d/"mb0-capacity-final.json").read_text())
if capacity["arrivals"]!=capacity["completed"]:raise ValueError("incomplete calibration")
rate=capacity["completed"]/capacity["last"]
jobs=[("tm1",["native","ray-default","model"]),("tm2",["model","native","ray-default"]),("tm4",["ray-default","model","native"])]
hashes={}
for i,(host,arms) in enumerate(jobs):
    traces={}
    variants=list(product(("low","high"),("stream","full")))
    for variant in variants[i:]+variants[:i]:
        level,mode=variant
        r=rate*(.3 if level=="low" else .8)
        n=12
        key="-".join(variant)
        traces[key]=dict(seed=451200+i*100+variants.index(variant)*17,stream=mode=="stream",rate=r,arrival=n/r,drain=60,window=n/r+60,deadline=45,offsets=[j/r for j in range(n)])
    name="mb0-formal-"+host
    p=d/(name+".json")
    with p.open("x") as f:json.dump(dict(arms=arms,traces=traces,capacity=rate,scope="one fixed A6000 per paired replicate"),f,indent=2)
    hashes[p.name]=hashlib.sha256(p.read_bytes()).hexdigest()
    helper=(d/"external_job.py").read_text().split("\ndriver=",1)[0]
    member=(d/"cluster_member.py").read_text()
    a=member.index("        def cfg(")
    b=member.index("    finally:\n        (run/",a)
    member=(member[:a]+"        exercise(run,management,api,wait)\n"+member[b:]).replace('get("GPU")==2','get("GPU")==1')
    body="PLAN="+repr(json.loads(p.read_text()))+"\n"+(d.parents[2]/"benchmarks/v01/chat.py").read_text()+"\n"+(d/"mb0_arms.py").read_text()+"\n"+member
    compile(body,"inner","exec")
    ip=["10.72.2.73","10.72.0.168","10.72.1.90"][i]
    tail=f"\nray.init(address='auto')\nray.get(ray.remote(num_cpus=4,num_gpus=1,max_retries=0,resources={{'node:{ip}':0.001}})(run).remote(driver,{name!r}))\n"
    (d/(name+".py")).write_text(helper+"\ndriver="+repr(body)+tail)
(d/"mb0-frozen.sha256").write_text("".join(h+"  "+str(d.relative_to(d.parents[2])/name)+"\n" for name,h in hashes.items()))
