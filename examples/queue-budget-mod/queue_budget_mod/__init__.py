"""Sample external Mod: propose one scoped activation from published state."""
import hashlib
import json
import math

from ride.sdk import PythonControllerAdapter, make_action, validate_snapshot


class Adapter(PythonControllerAdapter):
    module = "queue_budget_mod"
    role = "queue-activation"


def propose(config, *, status, model, snapshot, now):
    """Return an activate intent or a reason for deferring to the existing policy."""
    validate_snapshot(snapshot)
    name = config["model_service"]
    owner = config["request_owner"]
    if snapshot["owner_id"] != owner or snapshot["owner_uid"] != config["request_owner_uid"]:
        raise ValueError("Request-state owner changed")
    if snapshot["object"]["kind"] != "Instance" or snapshot["object"]["name"] != name:
        raise ValueError("Unexpected target")
    age = now - snapshot["observed_at"]
    if not math.isfinite(age) or not 0 <= age <= config["max_age_seconds"]:
        return {"reason": "stale observation"}
    waiting = status.get("waiting_requests")
    if type(waiting) is not int or waiting < 0:
        return {"reason": "queue depth unknown"}
    if waiting < config["queue_threshold"]:
        return {"reason": "queue below threshold"}
    if snapshot["state"].get("phase") != "inactive" or snapshot["object"]["uid"] is not None:
        return {"reason": "replica is not an unbound inactive member"}
    if (model.get("id") != name or model.get("ready") is not True or
            model.get("job_status") != "RUNNING" or
            model.get("job_id") != config["job_id"] or
            model.get("endpoint") != config["model_endpoint"]):
        return {"reason": "configured model job is not ready at its declared endpoint"}
    identity = [config["id"], name, snapshot["owner_uid"], snapshot["resource_version"],
                model["job_id"], model["endpoint"]]
    key = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
    intent = make_action(snapshot, "activate", {"replica": name, "job_id": model["job_id"],
                         "endpoint": model["endpoint"]}, operation_id=key, actor_id=config["id"])
    return {"intent": intent, "observed_waiting_requests": waiting,
            "expires_at": snapshot["observed_at"] + config["max_age_seconds"]}
