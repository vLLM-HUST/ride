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
