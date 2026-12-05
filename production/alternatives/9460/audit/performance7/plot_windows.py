"""Render primary formal windows from independent raw-window checks; preserve every failed arrival."""
import argparse
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from review import assess_window, digest, read

COLORS = {"ray-default": "#1f4775", "ride-off": "#277457", "ride-noop": "#976020", "ride-request": "#ab3e50"}
METRICS = [
    ("goodput", "On-time completions/s"),
    ("end_p95", "End-to-end P95 (s)"),
    ("ttft_p95", "Time to first token P95 (s)"),
    ("tpot_p95", "Time per output token P95 (s)"),
]


def read_windows(campaign):
    manifest = read(campaign / "frozen.json")
    checksum = digest(campaign / "frozen.json")
    if checksum != read(campaign / "freeze-receipt.json")["sha256"]:
        raise ValueError("Formal workload seal mismatch")
    mirror = campaign / "window-originals"
    complete = defaultdict(dict)
    with (mirror / "transfers.jsonl").open() as stream:
        for line in stream:
            entry = json.loads(line)
            if entry["group"] == "primary":
                key, name = entry["key"], entry["file"]
                if complete[key].setdefault(name, entry["sha256"]) != entry["sha256"]:
                    raise ValueError(f"Conflicting transfer digest for {key}/{name}")
    files = {"before.json", "after.json", "run.json", "resources.jsonl", "requests.jsonl",
             "replica-access.json", "npu-attestation.json"}
    rows = []
    for item in manifest["jobs"]:
        key = item["key"]
        if set(complete[key]) != files:
            continue
        folder = mirror / "primary" / key
        if any(digest(folder / name) != complete[key][name] for name in files):
            raise ValueError(f"Damaged mirror for {key}")
        meta = read(folder / "run.json")
        if any(meta.get(field) != value for field, value in item.items()):
            raise ValueError(f"Window differs from manifest: {key}")
        row = assess_window(folder)
        row.update(arm=item["arm"], replicas=item["replicas"], files=complete[key])
        rows.append(row)
    return {"seal": checksum, "protocol": manifest["protocol"], "planned": len(manifest["jobs"]), "windows": rows}


def plot(data, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D

    groups = defaultdict(list)
    for row in data["windows"]:
        groups[row["arm"], row["replicas"], row["rate"]].append(row)
    fig, axes = plt.subplots(4, 3, figsize=(12, 11), sharex=True, sharey="row")
    for col, width in enumerate((1, 2, 4)):
        axes[0, col].set_title(f"{width} model replica" + ("s" if width > 1 else ""))
        for index, (metric, label) in enumerate(METRICS):
            ax = axes[index, col]
            if col == 0:
                ax.set_ylabel(label)
            if index == len(METRICS) - 1:
                ax.set_xlabel("Offered requests/s")
            for arm, color in COLORS.items():
                rates = sorted(rate for name, n, rate in groups if name == arm and n == width)
                medians = []
                for rate in rates:
                    points = groups[arm, width, rate]
                    values = [r[metric] for r in points if r[metric] is not None]
                    ax.scatter([rate]*len(values), values, s=12, color=color, alpha=0.45)
                    if len(values) == 3 and len({r["seed"] for r in points}) == 3:
                        ax.vlines(rate, min(values), max(values), color=color, alpha=0.65)
                        medians.append(median(values))
                    else:
                        medians.append(float("nan"))
                ax.plot(rates, medians, color=color, lw=1.5)
            ax.grid(alpha=0.18)
            ax.spines[["top", "right"]].set_visible(False)
    figures = [Line2D([], [], marker="o", color=color, label=arm) for arm, color in COLORS.items()]
    count = len(data["windows"])
    fig.suptitle(f"9460 primary performance observations | {count}/{data['planned']} formal windows", y=.995)
    fig.legend(handles=figures, loc="upper center", bbox_to_anchor=(.5,.97), ncol=4, frameon=False)
    attribution_errors = sum(bool(r["missing_native_calls"] or r["duplicate_native_calls"]) for r in data["windows"])
    fig.text(.06, .025, "Points: individual trials. Lines: medians of three seeds. Bars: observed ranges. "
             "Latency: completed streams only.\nGoodput denominator: 120 s arrivals + 45 s drain. "
             f"Windows with request attribution errors: {attribution_errors}.")
    fig.tight_layout(rect=(0,.065,1,.935))
    fig.savefig(output, dpi=150)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("campaign", type=Path)
    parser.add_argument("output", type=Path, help="Directory for paired-window JSON and PNG")
    args = parser.parse_args()
    data = read_windows(args.campaign)
    if not data["windows"]:
        parser.exit(2, "No verified formal windows available.\n")
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / "formal-windows.json").write_text(json.dumps(data, indent=2) + "\n")
    plot(data, args.output / "formal-curves.png")
