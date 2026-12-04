"""Plot client-observed latencies at the first frozen calibration rate."""
import argparse
import hashlib
import json
import math
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def read_series(directory, protocol):
    spec = json.loads(protocol.read_bytes())
    meta = json.loads((directory / "run.json").read_bytes())
    expected = hashlib.sha256(protocol.read_bytes()).hexdigest()
    if (meta["protocol"] != expected or meta["phase"] != "calibration"
            or meta["rate"] != spec["calibration"]["rate_grid"][0]):
        raise ValueError("Expected the first rate of the locked calibration")
    rows = [json.loads(line) for line in (directory / "requests.jsonl").read_text().splitlines()]
    rows.sort(key=lambda row: row["index"])
    expected_count = math.ceil(meta["rate"] * meta["arrival_seconds"])
    if ([r["index"] for r in rows] != list(range(expected_count))
            or any(r["offset"] != r["index"]/meta["rate"] for r in rows)):
        raise ValueError("Calibration arrivals do not match the schedule")
    complete = [r for r in rows if r["outcome"] == "ok"]
    for r in complete:
        if ((r["prompt_tokens"],r["output_tokens"]) !=
                (spec["formal"]["prompt_tokens"],spec["formal"]["output_tokens"])
                or not r["offset"] <= r["first"] <= r["last"] <= r["end"]):
            raise ValueError("Invalid successful response")
    return rows, complete, spec["formal"]["request_deadline_s"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--protocol", type=Path, required=True)
    parser.add_argument("--series", nargs=2, metavar=("LABEL","DIRECTORY"), action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    fig, axes = plt.subplots(len(args.series), 1, sharex=True, sharey=True, squeeze=False,
                             figsize=(8, 1.1 + 2.4 * len(args.series)), layout="constrained")
    for ax, (label, directory) in zip(axes.flat, args.series):
        rows, complete, deadline = read_series(Path(directory), args.protocol)
        x = [r["offset"] for r in complete]
        total = [r["end"]-r["offset"] for r in complete]
        ttft = [r["first"]-r["offset"] for r in complete]
        ax.scatter(x, total, color="#215872", s=13, label="End to end")
        ax.scatter(x, ttft, color="#c26b26", marker="x", s=13, label="First content token")
        ax.axhline(deadline, linestyle="--", color="#812d38", label=f"{deadline:g} s deadline")
        ax.set_title(f"{label}   |   {len(complete)}/{len(rows)} complete, "
                     f"{sum(v <= deadline for v in total)}/{len(rows)} on time", loc="left")
        ax.set_ylabel("Latency (s)")
        ax.set_ylim(bottom=0)
        ax.spines[["right","top"]].set_visible(False)
    axes[0,0].legend(ncols=3,loc="center right",fontsize=8)
    axes[-1,0].set_xlabel("Scheduled arrival (s)")
    fig.savefig(args.output, dpi=180)


if __name__ == "__main__":
    main()
