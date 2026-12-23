"""Read-only R12 HLE screen for paired 200-case trials. No release authority."""
import math
from examples.r12_quality import compare, require


def screen(control, candidate, *, reference_rate, trial_rate):
    for rate in (reference_rate, trial_rate):
        require(type(rate) in (int, float) and math.isfinite(rate) and rate > 0, "rate")
    comparison = compare(control, candidate, count=200)
    ratio = trial_rate / reference_rate
    require(math.isfinite(ratio), "ratio")
    blockers = []
    if ratio < 2:
        blockers.append("throughput")
    if comparison["control_correct"] > comparison["candidate_correct"]:
        blockers.append("accuracy")
    if comparison["control_unresolved"] or comparison["candidate_unresolved"]:
        blockers.append("grading_incomplete")
    return dict(comparison=comparison, ratio=ratio, blockers=blockers,
                formal=False, release_authorized=False)
