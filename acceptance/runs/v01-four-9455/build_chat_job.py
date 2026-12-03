"""Build a workspace-scoped calibration or MB0 Ray Job from the paired deployment driver."""
import json, sys
from pathlib import Path
d=Path(__file__).resolve().parent
name,host=sys.argv[1:3]
plan=json.loads((d/(name+".json")).read_text())
inner=(d/"paired.py").read_text()
inner=inner[:inner.index("manifest=json.loads")]+inner[inner.index("def read("):]
inner=inner[:inner.index("def cancelled")]+inner[inner.index("def run():"):]
a=inner.index("for arm in ")
b=inner.index(":",a)
inner=inner[:a]+f"for arm in {plan['arms']!r}"+inner[b:]
i=inner.index("            for count in ")
j=inner.index("        except Exception as e:",i)
body=(d.parents[2]/"benchmarks/v01/chat.py").read_text()
inner=inner[:i]+"""            import asyncio
            for variant, config in PLANS.items():
                trace=out/(variant+".json")
                save(trace,config)
                asyncio.run(replay(base,model_path,trace,ad/variant))
""".replace("PLANS",repr(plan["traces"]))+inner[j:]
inner=inner.replace('print("ARM_ERROR",seed,arm','print("ARM_ERROR",arm').replace('print("ARM_TERMINAL",seed,arm','print("ARM_TERMINAL",arm')
inner=inner.replace('def run():',body+'\ndef run():')
runner=(d/f"paired-{host}.py").read_text()
head,rest=runner.split("\ndriver=",1)
head=head.replace("RIDE_RUN='paired-"+host+"'","RIDE_RUN="+repr(name))
tail=rest.split('\nray.init(address="auto")',1)[1]
(d/(name+".py")).write_text(head+"\ndriver="+repr(inner)+'\nray.init(address="auto")'+tail)
