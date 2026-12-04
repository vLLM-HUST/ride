"""Reconcile independently retained live candidate evidence (run inside the private operator workspace).

The capacity campaign can span successive isolated service generations. The mixed, SDK and
cancellation checks must identify the same mixed generation. An overall release additionally
requires the independent review of every frozen criterion and the final tagged service.
"""
import argparse
import json
from pathlib import Path
import sys
from verify import PROD, read

sys.path.insert(0,str(PROD/"serving"))
from audit import audit as capacity_audit
from mixed import audit as mixed_audit
from measure import check, records
sys.path.insert(0,str(PROD/"review"))
from audit_sdk import audit as sdk_audit


def reconcile(study, mixed, sdk, cancellation, capacity_seal, mixed_seal):
    capacity=capacity_audit(study,capacity_seal)
    check(capacity["framework_budget_met"] and all(r["passed"] for r in capacity["scaling"]),
          "Frozen capacity or overhead gate failed")
    dynamic=mixed_audit(mixed,mixed/"mixed-run",mixed_seal)
    check(not dynamic["failures"] and dynamic["effects"]>=6,"Mixed traffic has failures or missing effects")
    addon=sdk_audit(sdk)
    check(addon["model_evidence"]!="mock","SDK qualification ran with simulated model")
    cfg=read(mixed/"operator.json")
    check(addon["runtime_run"]==cfg["runtime_id"] and addon["model_job"]==cfg["model_job"],
          "SDK workflow belongs to another service")
    events=records(cancellation)
    def of(label):
        return [e for e in events if e["event"]==label]
    binding,=of("binding")
    check(binding["application"]==cfg["application"] and binding["model_job"]==cfg["model_job"],"Cancellation belongs to another application")
    cancel,=of("client_closed")
    check(not of("failed") and any(row.get("matches") for event in of("engine_log_readback")
          if event["request_id"]==cancel["request_id"] for row in event["rows"]),"Missing engine abort receipt")
    successes=of("done")
    full=of("response")
    check(len(successes)==2 and len(full)==2 and len({e["model"] for e in full})==2
          and {e["model"] for e in successes}=={e["model"] for e in full},"Missing dual-model recovery calls")
    reject,=of("unknown_model")
    check(400<=reject["status"]<500,"Unknown model was accepted")
    return {"capacity_windows":len(capacity["batches"]),"scaling":capacity["scaling"],
            "dynamic_arrivals":dynamic["arrivals"],"dynamic_actions":dynamic["effects"],
            "runtime":addon["runtime_run"],"model_job":addon["model_job"],"application":binding["application"],
            "sdk_jobs":addon["ray_jobs"],"hardware_scope":"Independent campaign, mixed and SDK data review only"}


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ["study","mixed","sdk","cancellation"]:
        parser.add_argument("--"+name,required=True,type=Path)
    parser.add_argument("--capacity-seal",required=True)
    parser.add_argument("--mixed-seal",required=True)
    args=parser.parse_args()
    print(json.dumps(reconcile(**vars(args)),indent=2))
