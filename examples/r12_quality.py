"""Read-only paired HLE review. Never grants release or formal acceptance."""
import hashlib
import json
import math
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def signature(row):
    return row["correct"], row["judge_status"]


def compare(left, right, *, count):
    """Keep every request, including unanswered and ungraded cases, in order."""
    require(type(count) is int and count in (48, 200), "unexpected pilot size")
    for group in (left, right):
        require(len(group) == count, "incomplete grades")
        ids = [r["case_id"] for r in group]
        require(all(isinstance(i, str) and i for i in ids) and len(set(ids)) == count,
                "empty or duplicate id")
        for r in group:
            ok, status = signature(r)
            require(isinstance(status, str) and status and type(r["solver_truncated"]) is bool,
                    "bad status")
            require((type(ok) is bool if status == "ok" else ok is None or ok is False),
                    "invalid correctness field")
    result = dict(total=count, control_correct=0, candidate_correct=0,
                  control_unresolved=0, candidate_unresolved=0,
                  gains=0, losses=0, losses_without_truncation=0, changed=0)
    for a, b in zip(left, right, strict=True):
        require(a["case_id"] == b["case_id"], "changed request order")
        for prefix, row in (("control", a), ("candidate", b)):
            result[prefix + "_correct"] += row["correct"] is True
            result[prefix + "_unresolved"] += row["judge_status"] != "ok"
        lost = a["correct"] is True and b["correct"] is not True
        result["losses"] += lost
        result["gains"] += a["correct"] is not True and b["correct"] is True
        result["losses_without_truncation"] += (
            lost and not a["solver_truncated"] and not b["solver_truncated"])
        result["changed"] += signature(a) != signature(b)
    require(result["gains"] - result["losses"] ==
            result["candidate_correct"] - result["control_correct"], "score delta")
    return result


def grades(path, expected_digest):
    data = Path(path).read_bytes()
    require(hashlib.sha256(data).hexdigest() == expected_digest, "grade file changed")
    return json.loads(data)


def audit_pair(trace, left, right, *, count):
    """Caller pins the trace and both grade files. Use original phase duration including drain."""
    require(trace["formal"] is False and trace["release_authorized"] is False, "private trials only")
    score = compare(left, right, count=count)
    a, b = trace["control"], trace["candidate"]
    require(a["requests"] == b["requests"] and len(a["requests"]) == count, "changed request set")
    for arm, gradeset in ((a, left), (b, right)):
        rows = arm["rows"]
        require(len(rows) == count and arm["peak"] == 16, "incomplete or wrong concurrency")
        require([r[0] for r in arm["requests"]] == [r["case_id"] for r in gradeset],
                "wrong grade order")
        for row, g in zip(rows, gradeset, strict=True):
            require(type(row["tokens"]) is int and row["tokens"] > 0
                    and row["truncated"] is g["solver_truncated"], "solver record")
            require(all(math.isfinite(row[k]) for k in ("start", "first", "end"))
                    and row["start"] <= row["first"] <= row["end"], "bad clock")
        total = sum(r["tokens"] for r in rows)
        span = max(r["end"] for r in rows) - min(r["start"] for r in rows)
        dt = arm["duration"]
        require(math.isfinite(dt) and dt >= span > 0 and total == arm["output"]
                and math.isclose(total / dt, arm["token_s"]), "invalid completion rate")
    score["speedup_vs_B1"] = b["token_s"] / a["token_s"]
    reasons = []
    if score["losses"] > score["gains"]:
        reasons.append("accuracy")
    if score["speedup_vs_B1"] <= 1:
        reasons.append("throughput")
    return dict(comparison=score, regressions=reasons, formal=False, release_authorized=False)
