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
