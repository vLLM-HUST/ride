"""Single instance-state writer. The operator binds each Mod endpoint to exact grants.

Run in the trusted control plane. Mods return intents and never receive the writer token.
Durable operation IDs live in the authoritative StateClient peer. No automatic write retry.
"""
import argparse
import json
import math
import os
from pathlib import Path
import time

from ride.sdk import PeerClient, StateClient, validate_action, verify_action_result
from ride.sdk.client import ApiError


def grants_by_actor(grants):
    table = {}
    writers = set()
    for row in grants:
        key = (row["owner_uid"], row["instance"])
        if key in writers or row["actor"] in table:
            raise ValueError("Conflicting instance writer or duplicate actor")
        if not row["parameters"] or not row["expected_state"]:
            raise ValueError("Explicit parameter constraints and readback required")
        writers.add(key)
        table[row["actor"]] = row
    return table


def apply(grant, proposal, state, now=time.time):
    action = validate_action(proposal["intent"])
    target = action["target"]
    if (action["actor_id"],action["owner_id"],action["owner_uid"],target["kind"],target["name"],action["action"],action["parameters"]) != (
            grant["actor"],grant["owner"],grant["owner_uid"],"Instance",grant["instance"],grant["action"],grant["parameters"]):
        return {"status":"REJECTED","reason":"outside grant"}
    # Reconcile the peer receipt before deciding whether any write is needed.
    try:
        receipt = verify_action_result(action,state.result(action["operation_id"]))
    except ApiError as error:
        if error.status != 404:
            raise
        receipt = None
    if receipt is None:
        before = state.observe_instance(target["name"])
        if (before["owner_uid"],before["object"],before["resource_version"]) != (
                action["owner_uid"],target,action["expected_resource_version"]):
            return {"status":"REJECTED","reason":"stale observation"}
        expires = proposal["expires_at"]
        if type(expires) not in (float,int) or not math.isfinite(expires) or not 0 < expires-now() <= grant["max_lifetime_seconds"]:
            return {"status":"REJECTED","reason":"expired or excessive decision lifetime"}
        receipt = state.apply(action)
    observed = state.observe_instance(target["name"])
    same = (observed["owner_uid"],observed["object"],observed["resource_version"]) == (
        receipt["owner_uid"],receipt["object"],receipt["resource_version"])
    matches = all(k in observed["state"] and observed["state"][k] == v for k,v in grant["expected_state"].items())
    return dict(status="APPLIED" if same and matches else "UNKNOWN",action_id=action["operation_id"],
                receipt=receipt,observed=observed)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("grants",type=Path)
    parser.add_argument("actor")
    args=parser.parse_args()
    grant=grants_by_actor(json.loads(args.grants.read_text()))[args.actor]
    # The actor is selected by this binding, never by an untrusted caller's self-reported id.
    try:
        proposal=PeerClient(grant["mod_endpoint"],timeout=2).get("/intent")
        if "intent" not in proposal:
            result={"status":"NO_ACTION","reason":proposal.get("reason")}
        else:
            state=StateClient(PeerClient(grant["state_endpoint"],timeout=5,token=os.environ["RIDE_EXECUTOR_TOKEN"]))
            result=apply(grant,proposal,state)
    except Exception as error:
        result={"status":"UNKNOWN","error":type(error).__name__,"message":str(error)}
    print(json.dumps(result,allow_nan=False))
    return 0 if result["status"] in ("APPLIED","NO_ACTION") else 3


if __name__=="__main__":
    raise SystemExit(main())
