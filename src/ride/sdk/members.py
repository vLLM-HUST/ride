"""Project a controller's live registry into existing RIDE instance snapshots.

No extra leases, replica counts or physical resource accounting. Evaluate
transition only on a fresh owner-local snapshot, never on client JSON.
"""

from .objects import make_snapshot


def inventory(owner_uid, rows, epochs, managed, draining):
    result = []
    for row in rows:
        name = row["worker_id"]
        epoch = epochs.get(name)
        actions = []
        if name in managed and epoch and row["status"] == "healthy":
            actions = ["resume" if name in draining else "drain"]
        result.append(
            make_snapshot(
                "Instance",
                name,
                epoch,
                "gennova-d",
                owner_uid,
                str(row.get("heartbeat_sequence", 0)),
                dict(
                    instance_id=row["instance_id"],
                    models=row["models"],
                    draining=name in draining,
                    actions=actions,
                ),
                {
                    k: v
                    for k, v in row.items()
                    if k not in ("endpoint", "worker_id", "instance_id", "models")
                },
            )
        )
    return result


def transition(snapshot, instance, epoch, action):
    state = snapshot["state"]
    if (
        not epoch
        or epoch != snapshot["object"]["uid"]
        or instance != state["instance_id"]
        or action not in state["actions"]
    ):
        raise ValueError("Unsupported action or stale member")
    return action == "drain"


def check_transfer(source, target):
    """Model equality alone never authorizes reading another engine's pages."""
    models = source["state"]["models"]
    if len(models) != 1 or models != target["state"]["models"]:
        raise ValueError("incompatible model services")
    raise NotImplementedError("No verified GenNova page export/import contract")


class Bindings:
    """Check caller-owned generation pins, never choose an owner for a Program.

    Scope is one ingress lifetime. No eviction or implicit rebinding on restart.
    """

    def __init__(self):
        self._pins = {}

    def accept(self, key, pin):
        if key in self._pins:
            return self._pins[key] == pin
        if len(self._pins) >= 4096:
            return False
        self._pins[key] = pin
        return True
