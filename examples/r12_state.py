"""Summarize a private B0 producer audit. Never promote observer clocks."""


def check_gdn(report, target, proof, post):
    if (report["proof"] != post["edges"] or post["source"] != target["capture"]
            or report["state"] != proof["index"]
            or proof["native_values_verified"] is not False or proof["qualified"] is not False):
        raise ValueError("Unbound or unexpected reference")
    rounds = []
    for item, layout, links in zip(report["rounds"], target["rounds"], proof["runs"], strict=True):
        stats = item["summary"]
        if (links["unresolved"] or links["n"] != layout["round"] or
                links["counts"]["reads"] != stats["state_reads"] or
                links["counts"]["cross_page"] != stats["cross_page"] or
                len(item["branches"]) != stats["waves"] or
                stats["waves"] != layout["waves"] or
                stats["scheduled"] != layout["events"]["scheduled_rows"] or
                stats["chunk_tokens"] + stats["recurrent_tokens"] != layout["events"]["required_rows"] or
                stats["denominator_certified"] is not False or stats["efficiency_percent"] is not None):
            raise ValueError("Inconsistent retained GDN accounting")
        rounds.append(dict(segments=stats["segments"], chunks=stats["chunks"],
                           state_reads=stats["state_reads"], cross_page=stats["cross_page"],
                           basic=stats["chunk_basic"] + stats["recurrent_basic"]))
    if len(rounds) != 3:
        raise ValueError("Missing repetition")
    return dict(rounds=rounds, denominator_certified=False, efficiency_percent=None,
                clock_eligible=False, release_authorized=False)
