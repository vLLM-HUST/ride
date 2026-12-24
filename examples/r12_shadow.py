"""Offline evidence from paired counterfactual replays. No score or clock inferred."""
from collections import Counter
import gzip
import hashlib
import json
import math

from examples.r12_draft import check_extents


def effects(rows, metrics, waves):
    totals = Counter()
    owners = Counter()
    groups = {}
    possible = {"other_request", "first_step_suffix", "prior_same_position", "unseen"}
    for w, i, pos, owner, kept, width, a, b, x, y in rows:
        if (not all(type(z) is int for z in (w, i, pos, kept, width))
                or not 0 <= w < waves or min(i, pos) < 0
                or owner not in possible or kept not in (-1, 0, 1, 2) or width not in (1, 2)
                or any(type(z) not in (int, float) or not math.isfinite(z) or z < 0
                       for z in (a, b, x, y))):
            raise ValueError("Invalid attention probe")
        meta, cells = groups.setdefault((w, i), ((kept, width, x, y), {}))
        if meta != (kept, width, x, y) or pos in cells:
            raise ValueError("Repeated position or mismatched attention row")
        cells[pos] = owner
        owners["extra_" + owner] += 1
        if kept == 2:
            owners["retained_extra_" + owner] += 1
        totals["positions"] += 1
        totals["responsive"] += int(max(a, b) > 0)
        totals["both"] += int(min(a, b) > 0)
        totals["retained_responsive"] += int(kept == 2 and max(a, b) > 0)
        if owner == "other_request":
            totals["foreign"] += 1
            totals["foreign_responsive"] += int(max(a, b) > 0)
            totals["retained_foreign_responsive"] += int(kept == 2 and max(a, b) > 0)
    for (kept, width, x, y), cells in groups.values():
        if len(cells) != width or max(cells) - min(cells) != width - 1:
            raise ValueError("Incomplete positions")
        owners[f"delta_{width}_kept_{kept}"] += 1
        totals["rows"] += 1
        totals["changed"] += int(max(x, y) > 0)
        totals["retained_changed"] += int(kept == 2 and max(x, y) > 0)
        if "other_request" in cells.values():
            totals["rows_with_foreign"] += 1
            totals["changed_with_foreign"] += int(max(x, y) > 0)
    expected = Counter({k: v for k, v in metrics.items() if k.startswith(
        ("extra_", "retained_extra_", "delta_1_kept_", "delta_2_kept_")) and v})
    if not groups or dict(owners) != dict(expected):
        raise ValueError("Observer population mismatch")
    return dict(totals)


def verify(directory, outputs):
    raw = (directory / "binding.json").read_bytes()
    binding = json.loads(raw)
    slots = json.loads((directory / "extent.json").read_bytes())
    check_extents(binding, slots, outputs)
    if slots["binding"] != hashlib.sha256(raw).hexdigest():
        raise ValueError("Wrong producer binding")
    rounds = []
    for n, item in enumerate(slots["rounds"], 1):
        data = (directory / f"paired-{n}.jsonl.gz").read_bytes()
        if item["paired"] != hashlib.sha256(data).hexdigest():
            raise ValueError("Unbound position probes")
        rows = list(map(json.loads, gzip.decompress(data).splitlines()))
        rounds.append(effects(rows, item["metrics"], binding["rounds"][n-1]["waves"]))
    return dict(rounds=rounds, total=dict(sum(map(Counter, rounds), Counter())),
                precision_impact=None, denominator_certified=False, release_authorized=False)
