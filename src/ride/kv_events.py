"""Translate exact, recoverable GenNova endpoints to Dynamo's vLLM CPU block events."""

import hashlib
import struct

BLOCK = 128


class Mirror:
    """One owner generation. No inference from prompts, and no page ownership."""

    def __init__(self):
        self.version = -1
        self.owners = {}
        self.blocks = {}

    def apply(self, version, reset, rows):
        if (
            type(reset) is not bool
            or type(version) is not int
            or version < 0
            or len(rows) > 256
        ):
            raise ValueError("invalid feed")
        if not reset and self.version == version:
            return []
        if self.version > version:
            raise ValueError("version regression")
        owners = {} if reset else self.owners.copy()
        cursor = self.version
        for seq, owner, ids in rows:
            if (
                type(owner) is not int
                or type(seq) is not int
                or not isinstance(ids, list)
            ):
                raise ValueError("invalid change")
            if reset:
                if seq != version or not ids:
                    raise ValueError("invalid reset")
            elif seq != cursor + 1:
                raise ValueError("event gap")
            cursor = seq
            if ids:
                if owner in owners or any(
                    type(t) is not int or not 0 <= t < 2**32 for t in ids
                ):
                    raise ValueError("invalid publication")
                owners[owner] = tuple(ids)
            elif owners.pop(owner, None) is None:
                raise ValueError("unknown retirement")
        if not reset and cursor != version:
            raise ValueError("incomplete delta")
        if len(owners) > 256 or sum(map(len, owners.values())) > 65536:
            raise ValueError("feed capacity")
        # Never credit a structural branch of a recurrent checkpoint. Publish
        # a block only when its complete ancestor chain is also recoverable.
        active = {(): None}
        blocks = {}
        for ids in sorted(set(owners.values()), key=len):
            if len(ids) % BLOCK or ids[:-BLOCK] not in active:
                continue
            key = (
                int.from_bytes(
                    hashlib.blake2b(
                        struct.pack(f"<{len(ids)}I", *ids), digest_size=8
                    ).digest(),
                    "big",
                )
                >> 1
            )
            if key in blocks or (key in self.blocks and self.blocks[key] != ids):
                raise ValueError("block identity collision")
            blocks[key] = ids
            active[ids] = key
        events = [
            ["BlockRemoved", [k], "CPU"]
            for k in reversed(self.blocks)
            if k not in blocks
        ]
        events.extend(
            [
                "BlockStored",
                [key],
                active[ids[:-BLOCK]],
                list(ids[-BLOCK:]),
                BLOCK,
                None,
                "CPU",
                None,
                None,
            ]
            for key, ids in blocks.items()
            if key not in self.blocks
        )
        self.owners, self.blocks, self.version = owners, blocks, version
        return events
