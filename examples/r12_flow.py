"""Summarize verified R12 SSE counts from first issue to final issue, excluding drain.

The service did not expose per-chunk token IDs. Prefix counts come from offsets
of a full-response re-encode. Diagnostic only, never used as a formal score.
"""
from hashlib import sha256
import json
import math
from pathlib import Path


def require(value, msg):
    if not value:
        raise ValueError(msg)


def summarize(trace, rows):
    calls = trace["rows"]
    require(len(calls) == len(rows) and len(rows) > 0, "coverage")
    cutoff = max(r["start"] for r in calls)
    duration = cutoff - min(r["start"] for r in calls)
    require(math.isfinite(duration) and duration > 0, "missing issue interval")
    for call, row in zip(calls, rows, strict=True):
        keys = ("prefix", "reencoded", "before", "frames", "native", "chars", "total_chars")
        require(all(type(row[k]) is int and row[k] >= 0 for k in keys), "invalid count")
        require(row["native"] == call["tokens"] and row["prefix"] <= row["reencoded"]
                and row["before"] <= row["frames"] and row["chars"] <= row["total_chars"], "range")
        if call["end"] < cutoff:
            require(row["prefix"] == row["reencoded"] and row["frames"] == row["before"]
                    and row["chars"] == row["total_chars"], "missing completed prefix")
    require(sum(r["native"] for r in rows) == trace["output"], "completion accounting")
    return dict(seconds=duration, native=trace["output"],
                retokenized=sum(x["reencoded"] for x in rows),
                sum_abs_error=sum(abs(x["native"] - x["reencoded"]) for x in rows),
                frames_s=sum(x["before"] for x in rows) / duration,
                characters_s=sum(x["chars"] for x in rows) / duration,
                retokenized_s=sum(x["prefix"] for x in rows) / duration)


def audit(trace_path, flow_path):
    raw = Path(trace_path).read_bytes()
    data = Path(flow_path).read_bytes()
    trace, flow = json.loads(raw), json.loads(data)
    require(sha256(raw).hexdigest() == flow["clock"], "wrong clock")
    for item in (trace, flow):
        require(item["formal"] is False and item["release_authorized"] is False, "wrong scope")
    require(trace["control"]["requests"] == trace["candidate"]["requests"], "changed requests")
    result = dict(source=sha256(data).hexdigest(), tokenizer=flow["tokenizer"],
                  native_prefix_count=False, formal=False, release_authorized=False)
    for side in ("control", "candidate"):
        require(flow[side]["native_token_ids_present"] is False, "unexpected token IDs")
        metrics = summarize(trace[side], flow[side]["rows"])
        require(all(flow[side][k] == v for k, v in metrics.items()), "summary mismatch")
        result[side] = metrics
    return result


if __name__ == "__main__":
    import sys
    print(json.dumps(audit(*sys.argv[1:]), indent=2))
