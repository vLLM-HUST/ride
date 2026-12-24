"""Check retained MTP2 geometry against the pinned B0. No elapsed-time estimate."""


def matrix_components(prefix, full, vocab, pairs):
    if not all(type(x) is int for x in (prefix, full, vocab, pairs)):
        raise ValueError("Integer counts required")
    if not (0 < vocab <= full <= prefix and full <= pairs):
        raise ValueError("Inconsistent retained populations")
    # One gated MTP layer with 16 attention heads, 2 KV heads and 8 active experts.
    h, q, kv, inner = 2048, 16 * 256, 2 * 256, 512
    return dict(draft_prefix_concat_fc=2 * (2 * h) * h * prefix,
                draft_prefix_key_value_projection=2 * h * (2 * kv) * prefix,
                draft_full_query_gate_projection=2 * h * (2 * q) * full,
                draft_full_attention_output=2 * q * h * full,
                draft_full_active_experts=2 * 3 * h * inner * 8 * full,
                draft_full_shared_expert=2 * 3 * h * inner * full,
                draft_full_router=2 * h * 257 * full,
                draft_full_causal_qk_av=4 * q * pairs,
                draft_retained_or_dependency_vocabulary=2 * h * 251392 * vocab)


def check_mtp(binding, slots, outputs):
    for record in (binding, slots, outputs):
        if any(record[key] is not False for key in ("formal", "clock_eligible", "release_authorized")):
            raise ValueError("Invalid observation scope")
    if (binding["source"] != slots["source"] or slots["audit"] != binding["audit"]
            or outputs["source"] != binding["audit"] or slots["kv_payload_verified"] is not False
            or slots["config"] != "5735acccfca6595b043c4d4511c5c194bb960c6a4685b257cd9c46aee18b050b"
            or slots["denominator_certified"] is not False or binding["denominator_certified"] is not False):
        raise ValueError("Mixed capture, model or invalid scope")
    totals = []
    for prod, row, pair in zip(binding["rounds"], slots["rounds"], outputs["pairs"], strict=True):
        g, c, m = row["geometry"], row["checks"], row["matrix"]
        if (pair["matches"] != 200 or pair["prefix"] != [256] * 200 or prod["retained"] != 51200
                or prod["retained_first_drafts"] < prod["retained_second_drafts"]
                or prod["retained_first_drafts"] > prod["consuming_rows"]
                or prod["producer_request_slots"] != prod["consuming_rows"] + prod["postcompletion_unretained_rows"]
                + prod["producer_slots_without_scheduled_consumer"]
                or row["versions"] != prod["producer_request_slots"] * 2
                or row["seed"] != prod["retained_first_drafts"] + prod["retained_second_drafts"]
                or row["seed"] > g["necessary_vocabulary_rows"]
                or g["effective_flops"] is not None or g["full_model_certificate"] is not False
                or row["first_issues"] or any(v for k, v in c.items() if k.startswith("bad_"))
                or c["kept"] + c["discarded"] != c["mapped_input_rows"]
                or c["kept"] != g["necessary_kv_prefix_rows"]
                or c["inspected_prefix_positions"] != g["necessary_full_causal_pairs"]):
            raise ValueError("Inconsistent MTP dependency or output")
        expected = matrix_components(c["kept"], g["necessary_full_rows"], g["necessary_vocabulary_rows"],
                                     c["inspected_prefix_positions"])
        if (m["components"] != expected or m["total_basic"] != sum(expected.values())
                or m["full_model_certificate"] is not False or m["scalar_arithmetic_included"] is not False):
            raise ValueError("Inconsistent MTP matrix accounting")
        totals.append(dict(accepted=row["seed"], producers=prod["producer_request_slots"],
                           verified=prod["consuming_rows"], prefix=c["kept"],
                           pairs=c["inspected_prefix_positions"], matrix_basic=m["total_basic"]))
    if len(totals) != 3:
        raise ValueError("Incomplete observations")
    return dict(rounds=totals, denominator_certified=False, efficiency_percent=None, release_authorized=False)


def check_extents(binding, report, outputs):
    """Refuse to certify any arithmetic that relies on an inconsistent second pass."""
    for rec in (binding, report, outputs):
        if any(rec[k] is not False for k in ("formal", "clock_eligible", "release_authorized")):
            raise ValueError("Not a diagnostic observation")
    if (report["source"] != binding["source"] or report["audit"] != binding["audit"]
            or outputs["source"] != report["audit"] or report["denominator_certified"] is not False
            or report["kv_payload_verified"] is not False):
        raise ValueError("Unbound observation")
    rows = []
    for prod, item, pair in zip(binding["rounds"], report["rounds"], outputs["pairs"], strict=True):
        m = item["metrics"]
        if any(type(v) is not int or v < 0 for v in m.values()):
            raise ValueError("Invalid observation count")
        if (pair["matches"] != 200 or pair["prefix"] != [256] * 200 or prod["retained"] != 51200
                or prod["waves"] * 2 != m["paged"] + m["uncached"]
                or sum(m[f"delta_{n}"] for n in range(3)) != prod["producer_request_slots"]
                or item["kv_payload_verified"] is not False or item["precision_impact"] is not None
                or item["closure_rejected"] != "The second MTP step does not extend the same actual prefix once"):
            raise ValueError("Unexpected closure evidence")
        for n in range(3):
            if sum(m.get(f"delta_{n}_kept_{k}", 0) for k in range(-1, 3)) != m[f"delta_{n}"]:
                raise ValueError("Incorrect retention partition")
        totals = [sum(m.get(f"delta_{n}_kept_{k}", 0) for n in range(3)) for k in range(3)]
        if (sum(totals) != prod["consuming_rows"] or sum(totals[1:]) != prod["retained_first_drafts"]
                or totals[2] != prod["retained_second_drafts"]):
            raise ValueError("Missing draft consumer")
        excess = m["delta_1"] + 2 * m["delta_2"]
        kept = m.get("delta_1_kept_2", 0) + 2 * m.get("delta_2_kept_2", 0)
        if (not excess or sum(v for k, v in m.items() if k.startswith("extra_")) != excess
                or sum(v for k, v in m.items() if k.startswith("retained_extra_")) != kept
                or m.get("same_step_collision", 0)):
            raise ValueError("Incorrect excess position accounting")
        rows.append(dict(extended=m["delta_1"] + m["delta_2"], excess=excess,
                         adopted=m.get("delta_1_kept_2", 0) + m.get("delta_2_kept_2", 0),
                         other_request=m.get("extra_other_request", 0),
                         retained_other_request=m.get("retained_extra_other_request", 0)))
    if len(rows) != 3:
        raise ValueError("Missing repetitions")
    return dict(rounds=rows, accepted=False, efficiency_percent=None, release_authorized=False)
