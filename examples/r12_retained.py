"""Account for speculative work after the last public output. Observations only."""
from examples.r12_quality import require


def check_wave(wave, waves, scheduled, padded, retained, *, finished, stopped, emits):
    if not (all(type(v) is int for v in (wave, waves, scheduled, padded, retained)) and
            0 <= wave < waves and 0 <= retained <= scheduled <= padded and scheduled > 0):
        raise ValueError("invalid wave geometry")
    if retained == 0:
        require(wave + 1 == waves and finished is True and stopped is True and emits is False,
                "unexplained empty wave")
    return dict(executed=padded, retained=retained, discarded=scheduled - retained,
                padding=padded - scheduled, after_stop=retained == 0)


def reconcile(audit, frames, plan):
    """The caller checks all file pins and the originating native clock."""
    require(audit["clock_eligible"] is False and audit["denominator_certified"] is False and
            audit["efficiency_percent"] is None and not audit["historical_pilot"], "scope")
    require(len(audit["three_rounds"]) == len(frames) == len(plan) == 3, "round coverage")
    changes = []
    for i, (a, f, p) in enumerate(zip(audit["three_rounds"], frames, plan, strict=True), 1):
        n = a["host_waves"]
        require(i == a["repetition"] == f["round"] and
                a["matching_with_clean_public_outputs"] == a["published_requests"] == 200 and
                a["observed_output_tokens"] == 51200, "output difference")
        require(n == a["device_waves_per_rank"] == f["host_waves"] ==
                p["device_verified_waves"] == p["host_waves"] and p["post_stop"] in (0, 1) and
                f["frames"] + p["post_stop"] == n, "unaccounted physical wave")
        require(0 <= f["different"] <= f["frames"] and f["different"] ==
                f["order_only"] + f["different_assignment"] and
                min(f["order_only"], f["different_assignment"]) >= 0, "frame accounting")
        changes.append(f["different"])
    return dict(changed_frames=changes, public_frames_identical=not any(changes),
                clock_eligible=False, denominator_certified=False, efficiency_percent=None,
                release_authorized=False)
