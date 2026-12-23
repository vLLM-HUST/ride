"""Attribute changes in paired HLE screens without issuing a release decision."""
import math
from examples.r12_quality import audit_pair, require


def breakdown(clock, flow, before, after, *, count):
    paired = audit_pair(clock, before, after, count=count)
    require(flow["formal"] is False and flow["release_authorized"] is False, "wrong scope")
    arms = ("control", "candidate")
    for key in arms:
        rate = flow[key]["retokenized_s"]
        require(math.isfinite(rate) and rate > 0, "invalid pre-drain rate")
        require(flow[key]["native"] == clock[key]["output"], "different completion count")
    lost = [i for i, (a, b) in enumerate(zip(before, after, strict=True))
            if a["correct"] is True and b["correct"] is not True]
    truncated = [i for i in lost if after[i]["solver_truncated"]]
    newly = [i for i in truncated if not before[i]["solver_truncated"]]
    require(len(lost) == paired["comparison"]["losses"], "different loss count")
    return dict(paired=paired, losses=lost, candidate_truncated_losses=truncated,
                newly_truncated_losses=newly,
                estimated_pre_drain_ratio=flow["candidate"]["retokenized_s"] / flow["control"]["retokenized_s"],
                output_volume_ratio=clock["candidate"]["output"] / clock["control"]["output"],
                formal=False, release_authorized=False)


def paired_latency(document):
    """Keep full windows and use common IDs only for a supplementary TTFT check."""
    from statistics import mean

    require(document["formal"] is False and document["release_authorized"] is False, "scope")
    arms = []
    result = dict(formal=False, release_authorized=False)
    for name in ("base", "ride"):
        rows = document[name]["rows"]
        index = {}
        for row in rows:
            key = row["id"]
            require(key and key not in index and row["source"] and row["output"], "bad receipt")
            require(all(math.isfinite(row[k]) for k in ("start", "first", "end"))
                    and 0 <= row["start"] < 300 and row["start"] <= row["first"] <= row["end"],
                    "invalid timeline")
            index[key] = row
        arms.append(index)
        def ttft(key):
            return index[key]["first"] - index[key]["start"]
        initial = sorted(k for k in index if index[k]["start"] < 60)
        require(initial, "empty initial window")
        values = sorted(map(ttft, initial))
        result[name] = dict(total=len(rows), initial=len(initial), mean_s=mean(map(ttft, index)),
                            initial_max_id=max(initial, key=ttft),
                            initial_p95_s=values[math.ceil(.95 * len(values)) - 1],
                            initial_p99_s=values[math.ceil(.99 * len(values)) - 1])
    a, b = arms
    common = sorted(a.keys() & b.keys())
    require(common and len(common) == document["common_ids"], "unpaired")
    require(all(a[k]["source"] == b[k]["source"] and a[k]["prompt"] == b[k]["prompt"]
                for k in common), "source changed")
    matches = sum(a[k]["output"] == b[k]["output"] for k in common)
    require(matches == document["identical_output"], "output count")
    result["matching_outputs"] = matches
    for scope, keys in (("common", common), ("common_initial", [
            k for k in common if max(a[k]["start"], b[k]["start"]) < 60])):
        require(keys, "no common requests in window")
        left, right = [[arm[k]["first"] - arm[k]["start"] for k in keys] for arm in arms]
        shifts = [y - x for x, y in zip(left, right, strict=True)]
        result[scope] = dict(total=len(keys), faster=sum(d < 0 for d in shifts),
                             base_mean_s=mean(left), ride_mean_s=mean(right),
                             largest_increase_s=max(shifts), largest_increase_id=keys[shifts.index(max(shifts))])
    return result
