"""Reconcile the repaired runs against the original traces, retaining their original names in evidence."""
import json,sys
from pathlib import Path
d=Path(__file__).resolve().parent
sys.path.insert(0,str(d.parent))
import audit_mb0 as baseline
class Paths:
    def __truediv__(self,name):
        if name.endswith(".json"):return d.parent/"runs/v01-four-9455"/name
        return d/name.replace("mb0-formal-","mb0-framework-")
baseline.D=Paths()
data=baseline.audit_mb0()
for r in data["batches"]:r["source"]=r["source"].replace("mb0-formal-","mb0-framework-")
(d/"mb0-fixed.json").write_text(json.dumps(data,indent=2)+"\n")
