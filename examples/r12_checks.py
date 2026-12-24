"""Audit two-rank target-shard markers in a private pilot. No release decision."""
from collections import Counter
import re


def check_shards(lines, width, checkpoints=(8, 1024, 5120)):
    if width not in (248320, 251392) or 8 not in checkpoints:
        raise ValueError("Unknown vocabulary or missing initial checks")
    required = {(r, n) for r in (0, 1) for n in (0, *checkpoints)}
    found = Counter()
    merged = []
    for line in lines:
        if "Greedy MTP output mismatch" in line or "TP2 winner mismatch" in line:
            raise ValueError("Native sampler mismatch")
        match = re.fullmatch(r"R12_SHARD_ACTIVE ([01]) (\d+)", line)
        if match:
            rank, size = map(int, match.groups())
            if size != width:
                raise ValueError("Wrong active width")
            found[rank, 0] += 1
            continue
        match = re.fullmatch(r"R12_SHARD_CHECK ([01]) (\d+) (\d+)", line)
        if match:
            rank, step, size = map(int, match.groups())
            if size != width or not step:
                raise ValueError("Invalid check")
            found[rank, step] += 1
            continue
        # Old multi-argument print calls could interleave at every field.
        # Only recognize the fully paired encoding. Never infer missing fields.
        for n in checkpoints:
            if line in {f"R12_SHARD_CHECKR12_SHARD_CHECK  {pair}  {n}{n}  {width}{width}"
                        for pair in ("01", "10")}:
                found[0, n] += 1
                found[1, n] += 1
                merged.append(n)
                break
    if any(found[k] != 1 for k in required):
        raise ValueError("Incomplete or duplicate rank markers")
    return dict(width=width, checked=list(checkpoints), merged=merged, release_authorized=False)
