"""Build a private R12 launch request. Never start or modify a serving process."""
from ride.sdk import objects
from ride.sdk.streaming import StreamAdmission


def c24(*, fixed=False):
    if type(fixed) is not bool:
        raise ValueError("Select fixed or ramped admission explicitly")
    return StreamAdmission(limit=24, initial=8 if fixed else 4, maximum=8, step=4)


def select(snapshot, profile):
    """Send the returned action to the pinned engine adapter for revalidation."""
    objects.validate_snapshot(snapshot)
    ref = snapshot["object"]
    model = ref["name"]
    generation = snapshot["owner_uid"]
    state = snapshot["state"]
    if (ref["kind"] != "Program" or snapshot["owner_id"] != "engine"
            or ref["uid"] != generation or len(generation) > 96
            or model not in ("qwen3.5-35b", "qwen3.5-9b", "intern-s2-preview")
            or state != {"model": model, "tp": 2, "mtp": 2}
            or any(type(state[k]) is not int for k in ("tp", "mtp"))):
        raise ValueError("Unexpected R12 program")
    allowed = {"original", "gdn-tiles", "gate-rows", "value64", "value-span", "value-stripe", "bounded-pair", "greedy-rows", "target-shards", "aligned-shards"}
    if model in ("qwen3.5-9b", "qwen3.5-35b"):
        allowed.update(("joint-pair", "native-pair"))
    if model == "intern-s2-preview":
        allowed.update(("intern-kv", "intern-kv-fp32", "intern-kv-experts"))
    if model == "qwen3.5-35b":
        allowed.add("overlap48")
    if model == "qwen3.5-9b":
        allowed.update(("seat72", "mix4096", "finish-prefill", "dense-nz", "turns", "one", "slice2048", "mc2down3072", "mc2down4096", "mix-ffn4096", "layout4096", "dense4096", "burst4096", "resident4096", "drain4096"))
    else:
        allowed.add("shared-stream")
    if profile not in allowed:
        raise ValueError("Profile unavailable for this model")
    return objects.make_action(snapshot, "SelectProfile", {"profile": profile},
                               operation_id=generation + "-" + profile,
                               actor_id="r12-qualification")


def fill_c24():
    """Test a faster ramp from four prefill credits toward twelve."""
    return StreamAdmission(limit=24, initial=4, maximum=12, step=1)


def balanced_c24():
    """Limit simultaneous prefill work to ten while maintaining 24 stream leases."""
    return StreamAdmission(limit=24, initial=4, maximum=10, step=1)


def surge_c24():
    """Open eight prefill slots and add one per two active decodes up to twelve."""
    return StreamAdmission(limit=24, initial=8, maximum=12, step=2)


def ramp_c24():
    """Test six initial FIFO credits with one more per active decode, capped at twelve."""
    return StreamAdmission(limit=24, initial=6, maximum=12, step=1)


def rise_c24():
    """Compare seven initial FIFO credits with the previous six, same cap and refill."""
    return StreamAdmission(limit=24, initial=7, maximum=12, step=1)


def capped_c24():
    """Keep six initial FIFO credits and narrow peak prefill contention by one."""
    return StreamAdmission(limit=24, initial=6, maximum=11, step=1)
