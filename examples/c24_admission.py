"""Explicit per-replica C24 trial. Hold a lease through upstream close.

The caller must time requests before entering, notify once on nonempty
generated content, then close the upstream before exiting the context.
Create a new policy only after draining the previous one.
"""
from ride.sdk.streaming import StreamAdmission


def c24(*, ramp: bool):
    if type(ramp) is not bool:
        raise ValueError("Explicit control or treatment required")
    if ramp:
        return StreamAdmission(limit=24, initial=6, maximum=11, step=1)
    return StreamAdmission(limit=24, initial=24, maximum=24, step=1)
