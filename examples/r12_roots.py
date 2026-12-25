"""Verify diagnostic MTP subcounts against the observed roots and isolated control."""
from .r12_draft import matrix_components


def check(report, binding, physical):
    if (report["mode"] not in ("guard", "shadow", "entry")
            or not report["source"] == binding["source"] == physical["source"]
            or report["binding"] != physical["binding"]
            or not report["audit"] == binding["audit"] == physical["audit"]
            or any(obj[key] is not False for obj in (report, binding, physical)
                   for key in ("formal", "clock_eligible", "denominator_certified", "release_authorized"))
            or len(report["rounds"]) != 3 or report["mode"] != physical["mode"]):
        raise ValueError("Not a matched set of diagnostic traces")
    controlled = report["mode"] == "guard"
    result = []
    for item, bound, pages in zip(report["rounds"], binding["rounds"], physical["rounds"], strict=True):
        cols = ("known_kv", "full", "vocabulary", "pairs")
        parts = matrix_components(*(item[k] for k in cols))
        roots = bound["retained_first_drafts"] + bound["retained_second_drafts"]
        extra = item["excess"]
        slots = item["unresolved_slots"]
        groups = ("first_step_suffix", "other_request", "prior_same_position", "unseen")
        if (set(extra) - set(groups) - {k+"_sensitive" for k in groups}
                or any(type(n) is not int or n < 0 for n in [*extra.values(), slots, item["additional_producers"]])
                or any(extra.get(k+"_sensitive", 0) > extra.get(k, 0) for k in groups)
                or not (slots <= extra.get("unseen", 0) and bool(slots) == bool(extra.get("unseen")))
                or sum(extra.get(k, 0) for k in groups) > pages["counts"]["excess"]
                or bound["retained"] != 51200 or item["roots"] != roots
                or item["full"] != roots + item["additional_producers"] or item["vocabulary"] != item["full"]
                or parts != item["known_matrix_components"] or sum(parts.values()) != item["known_matrix_sum"]
                or item["denominator_certified"] is not False or item["missing_replaced"] is not False):
            raise ValueError("Incomplete physical dependencies or inconsistent matrices")
        if controlled and (extra or pages["parts"]["components"] != parts
                           or item["control_geometry_agrees"] is not True):
            raise ValueError("Isolated control does not reproduce the reference geometry")
        result.append(dict(required_draft_roots=roots, known_matrix_sum=sum(parts.values()),
                           observed_other_request=extra.get("other_request", 0), unresolved_slots=slots))
    return dict(rounds=result, isolated_control=controlled, denominator_certified=False,
                efficiency_percent=None, release_authorized=False)


def entry_summary(report, binding, physical, extent, opening):
    review = check(report, binding, physical)
    if (report["mode"] != "entry" or extent["source"] != report["source"]
            or extent["binding"] != report["binding"] or opening["source"] != report["audit"]
            or opening["clock_eligible"] is not False or extent["denominator_certified"] is not False):
        raise ValueError("Unexpected input or timing claim")
    review["entry"] = []
    for row, measured, outputs in zip(report["rounds"], extent["rounds"], opening["pairs"], strict=True):
        detail = measured["entry"]
        count = detail["unseen_kept"]
        zeros = detail.get("unseen_kept_zero", 0)
        if (outputs["matches"] != 200 or outputs["prefix"] != [256]*200
                or count != measured["metrics"]["retained_extra_unseen"]
                or count != row["excess"]["unseen"] or count != detail["unseen_kept_entry_equal"]
                or not (0 <= zeros <= count)
                or detail["unseen_kept_sensitive"] != row["excess"]["unseen_sensitive"]
                or not measured.get("closure_rejected")):
            raise ValueError("Unknown entry dependence or mismatched output")
        review["entry"].append(dict(equal=count, nonzero=count-zeros, sensitive=detail["unseen_kept_sensitive"]))
    return review
