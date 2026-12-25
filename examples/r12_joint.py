"""Validate paired TP2 selector activation separately from the quality gate."""


def check(log, model):
    if model not in ("qwen3.5-35b", "qwen3.5-9b"):
        raise ValueError("Unsupported selector model")
    if "507035" in log or "R12 binding refused" in log:
        raise ValueError("Device or binding failure")
    family = "SHARD" if model == "qwen3.5-35b" else "GREEDY"
    for rank in (0, 1):
        required = [f"R12_PAIR_CHECK {rank} 150 124160", f"R12_PAIR_ACTIVE {rank} ",
                    f"R12_{family}_CHECK {rank} 8 248320", f"R12_{family}_ACTIVE {rank} "]
        if family == "SHARD":
            required.append(f"R12_BOUNDED_REUSE npu:{rank}")
        if not all(t in log for t in required):
            raise ValueError("Missing selector or bounded input evidence")
    return dict(paired=True, bounded_observed=all(f"R12_BOUNDED_REUSE npu:{rank}" in log for rank in (0, 1)),
                formal=False, release_authorized=False)
