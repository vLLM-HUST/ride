"""Durable intent and typed receipts for scoped external engine effects."""
import hmac
import time
from pathlib import Path

from .journal import Journal
from .objects import (RESULT_SCHEMA, make_snapshot, request_sha256,
                      validate_action, verify_action_result)


class ExternalActionOwner:
    def __init__(self, config, kind, action):
        self.config = config
        self.kind = kind
        self.action = action
        self.journal = Journal(config["state_file"], config["id"])
        self.key = Path(config["token_file"]).read_text().strip()
        if len(self.key) < 32 or not config.get("writer"):
            raise ValueError("A scoped writer and credential are required")

    def snapshot(self, observations):
        version = self.journal.snapshot().get("revision", 0)
        return make_snapshot(self.kind, self.config["deployment"], str(observations["deployed_at"]),
                             self.config["id"], self.config["_sha256"], str(version),
                             {"revision": version}, observations)

    def apply(self, request, credential, observe, execute):
        validate_action(request)
        if (not hmac.compare_digest(credential, self.key) or request["actor_id"] != self.config["writer"]
                or request["action"] != self.action):
            raise PermissionError("Action outside the configured grant")

        def prepare():
            before = self.snapshot(observe())
            if (request["target"] != before["object"] or request["owner_id"] != before["owner_id"]
                    or request["owner_uid"] != before["owner_uid"]
                    or request["expected_resource_version"] != before["resource_version"]):
                raise ValueError("Resource identity or version changed")
            return before

        def effect(before):
            result = execute(request["parameters"], before["observations"])
            response = {k: request[k] for k in ("operation_id", "actor_id", "owner_id", "owner_uid", "target", "action")}
            response.update(schema=RESULT_SCHEMA, request_sha256=request_sha256(request),
                            before_resource_version=before["resource_version"],
                            resource_version=str(int(before["resource_version"])+1),
                            object=before["object"], recorded_at=time.time(), result=result)
            return verify_action_result(request, response)

        def advance(state, response):
            state["revision"] = int(response["resource_version"])

        return self.journal.execute(request["operation_id"], request, effect, on_complete=advance, prepare=prepare)
