"""Verify image attribution, trace coverage and closed-loop performance."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import statistics
import sys

from PIL import Image

from online import PROMPTS


def require(condition, message):
    if not condition:
        raise ValueError(message)


def samples(path, mode, batch, levels=(1, 2, 4, 8), prefix="u3"):
    data = {}
    for line in (path / "samples.jsonl").read_text().splitlines():
        row = json.loads(line)
        c, i = key = row["concurrency"], row["index"]
        rid = f"{prefix}{mode}b{batch}c{c}i{i}"
        require(key not in data and row["request"] == rid and row["prompt"] == PROMPTS[i], rid)
        require(row["mode"] == mode and row["batch"] == batch, rid)
        require(0 <= row["start"] < row["finish"] <= row["elapsed"], rid)
        with Image.open(path / (rid + ".png")) as im:
            rgb = im.convert("RGB")
            require(im.size == (512, 512) and sha256(rgb.tobytes()).hexdigest() == row["sha256"], rid)
        data[key] = row
    require(data.keys() == {(0, 0)} | {(c, i) for c in levels for i in range(8)}, path)
    return data


def verify_steps(path, group, cap):
    ids = {s["request"] for s in group}
    events = Counter()
    hist = Counter()
    mixed = 0
    for line in (path / "trace.log").read_text().splitlines():
        if "U3_BATCH " not in line:
            continue
        event, _ = json.JSONDecoder().raw_decode(line.split("U3_BATCH ", 1)[1])
        clients = [s.split("-")[0] for s in event["request_ids"]]
        if not ids.intersection(clients):
            continue
        n = event["rows"]
        require(set(clients) <= ids and len(set(clients)) == len(clients) == n <= cap, event)
        require(event["input_shape"][0] == event["logits_shape"][0] == n, event)
        for rid, step in zip(clients, event["steps"], strict=True):
            events[rid, step, event["branch"]] += 1
        hist[n] += 1
        mixed += len(set(event["steps"])) > 1
    expected = {(rid, step, branch) for rid in ids for step in range(8)
                for branch in ("FULL", "UNCONDITIONAL")}
    require(events == Counter(expected), f"Incomplete step trace for {path} {sorted(ids)}: {len(events)}")
    return dict(rows=dict(hist), avg_rows=events.total()/hist.total(), mixed_step_forwards=mixed)


def report(root, modes):
    ref = samples(root / modes["native1"], "native", 1)
    step = samples(root / modes["step1"], "step", 1)
    recompute = samples(root / modes.pop("control"), "native", 1, levels=(1,))
    table = {}
    for label, directory in modes.items():
        mode, b = label[:-1], int(label[-1])
        data = samples(root / directory, mode, b)
        for c in (1, 2, 4, 8):
            group = [data[c, i] for i in range(8)]
            elapsed, = {s["elapsed"] for s in group}
            latencies = [s["seconds"] for s in group]
            info = dict(images_per_min=480/elapsed, p50=statistics.median(latencies),
                        max_seconds=max(latencies), exact=sum(s["sha256"] == ref[c, s["index"]]["sha256"]
                                                            for s in group))
            for name, reference in [("step_b1", step), ("recompute", recompute), ("own_c1", data)]:
                info["exact_" + name] = sum(
                    s["sha256"] == reference[1, s["index"]]["sha256"] for s in group)
            require(len({s["sha256"] for s in group}) == len(group), "Duplicate image within group")
            if mode == "step":
                info.update(verify_steps(root / directory, group, b))
                if b > 1 and c >= b:
                    require(b in info["rows"], f"No actual B{b} recorded at C{c}")
            table[f"{label}-c{c}"] = info
    if (root / "stagger").exists():
        path = root / "stagger"
        delayed = samples(path, "step", 2, levels=(2,), prefix="offset")
        group = [delayed[2, i] for i in range(8)]
        table["stagger"] = dict(verify_steps(path, group, 2),
                                offset=group[1]["start"] - group[0]["start"],
                                exact_step_b1=sum(r["sha256"] == step[1, r["index"]]["sha256"]
                                                  for r in group))
    return table


if __name__ == "__main__":
    print(json.dumps(report(Path(sys.argv[1]), dict(v.split("=", 1) for v in sys.argv[2:])), indent=2))
