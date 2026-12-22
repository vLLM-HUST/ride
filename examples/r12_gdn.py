"""Gate private TP2 GDN profiles using raw replay timings and placement receipts."""
import hashlib
import json
import math
from pathlib import Path
from statistics import median

WORKER = "19e88461f13446c7de58ef126ce09f5bf5099fa1a0b72d8930ab3e720710e42d"
STOCK = "135bac7406d18b2e58fde579d18c053abb3aba6d2c1a5f4b91c7a8a6931b9109"
PROFILES = {
    "value-span": "cef67b27a4d799b95f7803a293cfb8eff35e633115fd3a0940f90759bf50d70f",
    "value-stripe": "777a9c29dd483ad934d5b5c6dd84692d43a76de50d2eb3e07b3b6ef0599084df",
}
WIDTHS = (48, 24, 40, 12, 6, 3)


def check_row(row, width):
    x, y = row["ms"]
    if (row["t"] != width or row["identical"] is not True or row["graphs"] != 12
            or row["replays"] != 8 or len(x) != 40 or len(y) != 40
            or not all(type(v) in (int, float) and math.isfinite(v) and v > 0 for v in x + y)):
        raise ValueError("Incomplete numerical or timing evidence")
    wins = sum(a > b for a, b in zip(x, y))
    saving = median(a - b for a, b in zip(x, y))
    if (row["wins"] != wins or row["paired_saved_ms"] != saving
            or row["median_ms"] != [median(x), median(y)]):
        raise ValueError("Timing summary mismatch")
    return wins >= 32 and saving > .03 * median(x)


def verify(folder, *, plan_sha, seal_sha, physical, profile):
    def read(path, expected):
        body = path.read_bytes()
        if hashlib.sha256(body).hexdigest() != expected:
            raise ValueError("Digest mismatch")
        return json.loads(body)

    if (len(physical) != 2 or len(set(physical)) != 2
            or not all(type(i) is int and i >= 0 for i in physical)):
        raise ValueError("Expected two physical NPUs")
    if profile not in PROFILES:
        raise ValueError("Profile not available")
    folder = Path(folder)
    plan = read(folder / "prepared.json", plan_sha)
    m = folder / "measurement"
    seal = read(m / "seal.json", seal_sha)
    if (plan["physical"] != list(physical) or plan["logical"] != [0, 1]
            or plan["worker"] != ["tile_worker.py", WORKER] or tuple(plan["widths"]) != WIDTHS
            or plan["sources"] != {"stock": STOCK, "value_tiles": PROFILES[profile]}
            or plan["qualified"] is not False or plan["release_authorized"] is not False):
        raise ValueError("Different experiment")
    for name, digest in seal.items():
        if (name != Path(name).name or (m / name).is_symlink()
                or hashlib.sha256((m / name).read_bytes()).hexdigest() != digest):
            raise ValueError("Invalid measurement file")

    def item(key):
        return read(m / (key + ".json"), seal[key + ".json"])

    meta, devices, lease = item("runtime"), item("mapping"), item("resource-admission")
    closed = item("tile.closed")
    if (meta["plan"] != plan_sha or meta["worker"] != WORKER
            or devices["physical_cards"] != list(physical) or devices["logical_cards"] != [0, 1]
            or lease["physical_cards"] != list(physical) or lease["admitted"] is not True
            or closed["accepted"] is not True or closed["trace_sha256"] != seal["tile.jsonl"]
            or closed["kernel_echild"] is not True or closed["sampling_error"] is not None
            or closed["within_budget"] is not True or item("after")["leases_held_for_sample"] is not True):
        raise ValueError("Incomplete device or process closure")
    ranks = [item("kernel-0"), item("kernel-1")]
    eligible = []
    for width, a, b in zip(WIDTHS, *ranks, strict=True):
        passed = [check_row(row, width) for row in (a, b)]
        if all(passed):
            eligible.append(width)
    summary = json.loads((folder / "screen.json").read_bytes())
    if summary != dict(prepared=plan_sha, seal=seal_sha, candidate_widths=eligible,
                       formal=False, release_authorized=False):
        raise ValueError("Screen mismatch")
    if tuple(eligible) != WIDTHS:
        raise ValueError("Missing eligible decode widths")
    return profile
