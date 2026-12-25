"""Keep pre-intervention accuracy separate from the C24 admission comparison."""


def review(observations, base, trial):
    left, right = observations
    for item, arm in zip(observations, [base, trial], strict=True):
        if (item["manifest"] != arm["manifest"] or item["summary"] != arm["bindings"]["mmlu-summary.json"]
                or not item["quality_end"] <= item["warmup_start"] < item["c24_start"]
                or len(item["cases"]) != 200 or len({x[0] for x in item["cases"]}) != 200
                or any(len(x) != 4 or type(x[2]) is not bool or type(x[3]) is not bool for x in item["cases"])
                or sum(x[2] for x in item["cases"])/200 != arm["mmlu_accuracy"]):
            raise ValueError("Invalid pre-intervention quality evidence")
    pairs = list(zip(left["cases"], right["cases"], strict=True))
    if any(x[0] != y[0] for x, y in pairs):
        raise ValueError("Unmatched MMLU requests")
    return dict(correct=[sum(v[2] for v in item["cases"]) for item in observations],
                truncated=[sum(v[3] for v in item["cases"]) for item in observations],
                same_answer=sum(x[1] == y[1] for x, y in pairs),
                gained=sum(not x[2] and y[2] for x, y in pairs),
                lost=sum(x[2] and not y[2] for x, y in pairs),
                quality_regressed=trial["mmlu_accuracy"] < base["mmlu_accuracy"],
                intervention_effect_identified=False, release_authorized=False)
