"""Verify diagnostic MTP subcounts against the observed roots and isolated control."""
from .r12_draft import matrix_components


def check(report, binding, physical):
    if (report["mode"] not in ("guard", "shadow", "entry", "origin")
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
    if (report["mode"] not in ("entry", "origin") or extent["source"] != report["source"]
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


def verify_origins(report, binding, physical, extent, opening, sources):
    """Check completeness of the provenance partition without admitting a model clock."""
    review = entry_summary(report, binding, physical, extent, opening)
    if (report["mode"] != "origin" or sources["capture"] != report["source"]
            or any(sources[k] is not False for k in ("formal", "release_authorized", "denominator_certified"))):
        raise ValueError("Unexpected provenance claim")
    labels = ("warmup", "earlier_round", "prewarm_zero", "ambiguous", "unmatched", "unknown")
    review["origin"] = []
    for n, (expected, row) in enumerate(zip(review["entry"], sources["rounds"], strict=True), 1):
        counts = row["counts"]
        if (row["round"] != n or row["compared"] != expected["equal"]
                or set(counts) - {k+s for k in labels for s in ("", "_zero", "_nonzero", "_sensitive")}
                or any(type(v) is not int or v < 0 for v in counts.values())
                or (n == 1 and counts.get("earlier_round", 0))
                or counts.get("prewarm_zero_nonzero", 0)):
            raise ValueError("Invalid source partition")
        for label in labels:
            count = counts.get(label, 0)
            if (count != counts.get(label+"_nonzero", 0) + counts.get(label+"_zero", 0)
                    or counts.get(label+"_sensitive", 0) > count):
                raise ValueError("Inconsistent source counts")
        for suffix, key in (("", "equal"), ("_nonzero", "nonzero"), ("_sensitive", "sensitive")):
            if sum(counts.get(k+suffix, 0) for k in labels) != expected[key]:
                raise ValueError("Source totals do not match read evidence")
        unresolved = sum(counts.get(k, 0) for k in ("ambiguous", "unmatched", "unknown"))
        if (len(row["layer"]) != 1 or row["prewarm_zero"] != [True, True]
                or row["warm_calls"] < 1):
            unresolved = row["compared"]
        review["origin"].append(dict(compared=row["compared"], unresolved=unresolved,
                                     external_writes=sum(counts.get(k, 0) for k in labels[:2])))
    return review


def check_linked_work(walk, ledger):
    """Compare physical roots and in-run component sums. External state remains separate."""
    if (walk["mode"] != ledger["mode"] or walk["mode"] not in ("entry", "origin")
            or any(walk[k] != ledger[k] for k in ("source", "binding", "audit", "config", "tool", "tool2"))
            or len(ledger["rounds"]) != 3
            or any(ledger[k] is not False for k in ("formal", "clock_eligible", "denominator_certified",
                                                   "release_authorized"))):
        raise ValueError("Mismatched trace")
    result = []
    for detail, item in zip(walk["rounds"], ledger["rounds"], strict=True):
        parts = item["components"]
        low, high = item["prefill"]
        if (item["requests"] != 200 or not 0 < item["target_inputs"] <= item["target_final"]
                or not 0 < low <= high
                or any(type(v) is not int or v < 0 for v in parts.values())
                or any(parts.get(k) != v for k, v in detail["known_matrix_components"].items())
                or not {"target_vocabulary", "target_causal_qk_av", "target_gdn_recurrence",
                        "target_active_expert", "target.moe_router", "draft.full_moe_router"} <= set(parts)
                or any(item[k] is not False for k in ("external_production_included", "necessary_work_certified",
                                                      "denominator_certified"))
                or item["efficiency_percent"] is not None
                or [sum(parts.values()) + n for n in (low, high)] != item["conditional_totals"]):
            raise ValueError("Invalid in-run work accounting")
        result.append(item["conditional_totals"])
    return dict(in_run_only=result, denominator_certified=False, release_authorized=False)
