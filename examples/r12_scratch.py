"""Audit a private causal MTP trial and its optional per-row scratch pages."""


def audit_trial(doc, outputs):
    mode = doc["mode"]
    if (mode not in ("causal", "guard") or outputs["source"] != doc["audit"]
            or len(doc["rounds"]) != 3 or doc["eligible_as_baseline"] is not False
            or doc["denominator_certified"] is not False or doc["kv_payload_verified"] is not False
            or any(row[k] is not False for row in (doc, outputs)
                   for k in ("release_authorized", "formal", "clock_eligible"))):
        raise ValueError("Unbound trial or invalid scope")
    result = []
    for item, obs in zip(doc["rounds"], outputs["pairs"], strict=True):
        changes = obs["prefix"]
        if (len(changes) != 200 or any(type(x) is not int or not 0 <= x <= 256 for x in changes)
                or obs["matches"] != changes.count(256)):
            raise ValueError("Bad generation comparison")
        stats, errors = item["counts"], item["records"]
        if (stats["excess"] or stats.get("same_call_alias") or stats.get("unseen")
                or stats.get("wrong_owner_or_position", 0) != len(errors)
                or stats["prefix_positions"] != stats["owned"] + len(errors)):
            raise ValueError("Unclosed physical population")
        affected = set()
        seen = set()
        for record in errors:
            w, step, i = record["wave"], record["step"], record["case"]
            owner, old = record["previous"]
            if (owner == i or old != record["position"] or record["last_write"][0] > w
                    or type(record["required"]) is not bool or record["position"] > record["selected"]):
                raise ValueError("Not an observed cross-request overwrite")
            key = (w, step, i, record["position"])
            if key in seen:
                raise ValueError("Repeated evidence")
            seen.add(key)
            affected.add((i, owner, record["position"]))
        transfers = item.get("redirected", [])
        if mode == "guard":
            if not transfers or item["capacity"] <= 0:
                raise ValueError("Missing private page evidence")
            used = set()
            for t in transfers:
                block = t["block"]
                if (not 0 <= t["row"] < 32 or block != item["capacity"] + t["row"]
                        or t["slot"] != 128 * block or t["position"] <= 0 or t["position"] % 128
                        or (t["wave"], block) in used):
                    raise ValueError("Invalid scratch mapping")
                used.add((t["wave"], block))
        elif transfers:
            raise ValueError("Unexpected scratch evidence")
        result.append(dict(owned=stats["owned"], conflicts=len(errors),
                           necessary=sum(z["required"] for z in errors), sources=sorted(map(list, affected)),
                           redirected=len(transfers), same=obs["matches"]))
    return dict(rounds=result, denominator_certified=False, release_authorized=False)
