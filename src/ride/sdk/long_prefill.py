"""Experimental Qwen3.5-9B R11 C8, 32K resident prefill tie-breaker.

The engine retains admission, grant accounting, budgets and decode priority.
Return the native preference on at least four of every six steps. A result
is a preference only, never authority to create or extend a grant.
"""


def prefer_finish(*, step, budget, decodes, prefills, residents, slots, native):
    """Use (prompt length, arrival time) by resident ID, all in scheduler units."""
    if step % 6 not in (2, 5) or budget not in (3072, 4096):
        return native
    ready = [(key, n, new) for key, n, eligible, new in prefills if eligible and n > 0]
    if len(ready) < 4 or any(n <= 256 or (new and n < 32768) for _, n, new in ready):
        return native
    live = [(key, n) for key, n, new in ready if not new]
    if not live or len(live) + min(slots, len(ready) - len(live)) < 4:
        return native
    if any(key not in residents or residents[key][0] < 32768 for key, _ in live):
        return native
    remaining = budget - sum(n for _, n in decodes)
    key, n = min(live, key=lambda pair: (pair[1], residents[pair[0]][1]))
    return key if n <= remaining else native
