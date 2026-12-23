"""RIDE request for an isolated, non-scoring Intern native admission experiment."""
from ride.sdk import objects


def barrier(snapshot):
    objects.validate_snapshot(snapshot)
    ref = snapshot["object"]
    uid = ref["uid"]
    if (ref["kind"] != "Program" or ref["name"] != "intern-s2-preview"
            or snapshot["owner_id"] != "engine" or snapshot["owner_uid"] != uid
            or len(uid) > 80 or snapshot["state"] != {
                "private": True, "count": 200, "max_tokens": 256, "tp": 2, "mtp": 2}
            or snapshot["state"]["private"] is not True
            or any(type(snapshot["state"][k]) is not int for k in ("count", "max_tokens", "tp", "mtp"))):
        raise ValueError("Expected the private native 200-request trial")
    return objects.make_action(snapshot, "SelectProfile", {"profile": "native-batch-200"},
                               operation_id=uid + "-native-batch-200", actor_id="r12-qualification")


def initial_admission(snapshot):
    """Allow startup pacing only on a sealed, non-timed observer."""
    objects.validate_snapshot(snapshot)
    uid, state, obj = snapshot["owner_uid"], snapshot["state"], snapshot["object"]
    if (obj["name"] != "intern-s2-preview" or obj["kind"] != "Program"
            or snapshot["owner_id"] != "engine" or len(uid) > 80
            or obj["uid"] != uid or state.get("private") is not True or state.get("timing") is not False
            or set(state) != {"private", "timing", "count", "max_tokens", "tp", "mtp", "initial", "clean"}
            or any(type(state[k]) is not int or state[k] != value for k, value in
                   dict(count=200, max_tokens=256, tp=2, mtp=2).items())
            or not isinstance(state["clean"], str) or len(state["clean"]) != 64
            or any(c not in "0123456789abcdef" for c in state["clean"])
            or len(state["initial"]) != 3
            or any(len(x) != 2 or x[0] != 1 or x[1] not in (1, 2)
                   or any(type(v) is not int for v in x) for x in state["initial"])):
        raise ValueError("Unqualified initial admission")
    return objects.make_action(snapshot, "SelectProfile", {
        "profile": "initial-admission", "initial": state["initial"], "clean": state["clean"]},
                               operation_id=uid + "-initial", actor_id="r12-qualification")
