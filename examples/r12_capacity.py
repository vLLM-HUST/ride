"""Conditional C16 MTP2 screens for paired HLE runs, independent of runtime policy."""
import math


def screen(baseline, candidate, intervals, reports):
    """Rates use completed tokens over first issue to last completion.

    Supply every (start, end, completed_tokens) row in matched request order.
    Callers verify matching request bodies, deployment and rank event records.
    Intervals are steady target-to-target milliseconds for one rank.
    Reports contain (accepted_tokens, drafted_tokens) per full reporting period.
    """
    def rate(rows):
        events = []
        total = work = 0
        if len(rows) != 200:
            raise ValueError("Expected the entire fixed population")
        for start, end, tokens in rows:
            if (not all(type(x) in (float, int) and math.isfinite(x) for x in (start, end))
                    or end <= start or type(tokens) is not int or not 0 < tokens <= 16384):
                raise ValueError("Invalid clock or output length")
            events.extend([(start, 1), (end, -1)])
            total += tokens
            work += end - start
        events.sort()
        peak = live = 0
        for _, delta in events:
            live += delta
            peak = max(peak, live)
        if peak != 16 or live:
            raise ValueError("Expected C16")
        seconds = events[-1][0] - events[0][0]
        return total / seconds, total, seconds, work / 16

    base = rate(baseline)[0]
    now, tokens, seconds, filled = rate(candidate)
    if not intervals or not reports:
        raise ValueError("Missing steady replay or acceptance data")
    duration = count = 0
    for n, mean_ms in intervals:
        if (type(n) is not int or n <= 0 or type(mean_ms) not in (float, int)
                or not math.isfinite(mean_ms) or mean_ms <= 0):
            raise ValueError("Invalid replay interval")
        duration += mean_ms * n
        count += n
    accepted = drafted = 0
    for a, d in reports:
        if type(a) is not int or type(d) is not int or d <= 0 or not 0 <= a <= d:
            raise ValueError("Invalid draft counts")
        accepted += a
        drafted += d
    length = 1 + 2 * accepted / drafted
    cadence = duration / count
    goal = 2 * base
    return dict(ratio=now / base, goal_tps=goal, seconds_to_save=seconds - tokens / goal,
                fixed_service_ratio=tokens / filled / base, mean_length=length,
                ideal_cadence_ms=48000 / goal, observed_length_cadence_ms=16000 * length / goal,
                ideal_ratio_at_fixed_cadence=48000 / cadence / base,
                required_length=goal * cadence / 16000, observed_cadence_ms=cadence)
