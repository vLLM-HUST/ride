"""Paired HLE accelerator replay intervals on the host clock. No kernel attribution."""
from pathlib import Path
import hashlib
import json
from statistics import mean


def describe(path, arm, rank):
    raw = Path(path).read_bytes()
    expected = {v['log']: v['steady'] for v in arm['interval']}
    seal = hashlib.sha256(raw).hexdigest()
    if seal not in expected or len(expected) != 2:
        raise ValueError("Different rank log")
    rows = arm['rows']
    start = min(r['issued'] for r in rows)
    stop = max(r['issued'] for r in rows)
    records = list(map(json.loads, raw.splitlines()))
    ranks = {r["rank"] for r in records if "rank" in r}
    events = [r for r in records
              if r['event'] == 'graph_replay' and start < r['time'] < stop]
    if not events or ranks != {rank}:
        raise ValueError("Missing or mixed ranks")
    halves = [(1000*(b['time'] - a['time']), 1000*(c['time'] - b['time']))
              for a, b, c in zip(events, events[1:], events[2:])
              if a['target'] and not b['target'] and c['target']
              and a['tokens'] == b['tokens'] == c['tokens'] == 48]
    if len(halves) != expected[seal]['n'] or not halves:
        raise ValueError("Different step population")
    target, draft = map(mean, zip(*halves))
    if abs(target + draft - expected[seal]['mean_ms']) > 1e-6:
        raise ValueError("Step time mismatch")
    return dict(rank=rank, n=len(halves), target_to_draft_ms=target,
                draft_to_target_ms=draft, total_ms=target+draft, log=seal)


def paired(trace, left, right):
    out = {"formal": False, "release_authorized": False}
    for name, base in (("control", left), ("candidate", right)):
        groups = {}
        for path in sorted(Path(base).glob("microflow-*.jsonl")):
            with path.open() as f:
                rank = next(row["rank"] for row in map(json.loads, f)
                            if "rank" in row)
            if rank in groups:
                raise ValueError("Duplicate worker")
            groups[rank] = describe(path, trace[name], rank)
        if set(groups) != {0, 1}:
            raise ValueError("Two ranks required")
        out[name] = [groups[0], groups[1]]
    return out
