"""Compare a crossover of native/Omni runs, excluding loading and warmups."""
import hashlib
import json
import math
from pathlib import Path
from statistics import median
import sys

from benchmark import PROMPTS


def read(folder, engine):
    from PIL import Image
    if not (folder / "complete").is_file():
        raise ValueError(f"Incomplete run {folder}")
    rows = {}
    for line in (folder / "samples.jsonl").read_text().splitlines():
        row = json.loads(line)
        n, r, i = key = row["size"], row["iteration"], row["index"]
        if (key in rows or row["engine"] != engine or row["prompt"] != PROMPTS[i]
                or row["file"] != f"{n}-{r}-{i}.png" or (row["steps"], row["seed"]) != (8, 42)
                or not math.isfinite(row["seconds"]) or row["seconds"] <= 0):
            raise ValueError(f"Invalid sample {folder} {key}")
        with Image.open(folder / row["file"]) as image:
            digest = hashlib.sha256(image.convert("RGB").tobytes()).hexdigest()
            if image.size != (n, n) or digest != row["rgb_sha256"]:
                raise ValueError(f"Bad output {folder} {key}")
        rows[key] = row
    expected = {(n, r, i) for n in (512, 1024) for r in range(-1, 3)
                for i in range(1 if r == -1 else len(PROMPTS))}
    if set(rows) != expected:
        raise ValueError(f"Missing or unexpected samples {folder}")
    return rows


def compare(root):
    report = {}
    versions = None
    for card in ("head", "worker"):
        pair = {k: read(root / card / k, k) for k in ("native", "omni")}
        for rows in pair.values():
            for row in rows.values():
                versions = versions or row["packages"]
                if versions != row["packages"]:
                    raise ValueError("Inconsistent environments")
        for size in (512, 1024):
            keys = [k for k in pair["native"] if k[0] == size and k[1] >= 0]
            result = {"n_per_engine": len(keys)}
            for engine, data in pair.items():
                times = sorted(data[k]["seconds"] for k in keys)
                result[engine] = dict(p50_s=median(times), p95_s=times[math.ceil(.95*len(times))-1],
                                      images_per_minute=60*len(times)/sum(times))
            result["mismatches"] = [k for k in keys if
                                    pair["native"][k]["rgb_sha256"] != pair["omni"][k]["rgb_sha256"]]
            if not result["mismatches"]:
                result["p50_speedup"] = result["native"]["p50_s"] / result["omni"]["p50_s"]
            report[f"{card}-{size}"] = result
    return dict(packages=versions, runs=report)


if __name__ == "__main__":
    summary = compare(Path(sys.argv[1]))
    print(json.dumps(summary, indent=2))
    if any(row["mismatches"] for row in summary["runs"].values()):
        raise SystemExit("Output mismatch, no equivalent-quality speedup claim")
