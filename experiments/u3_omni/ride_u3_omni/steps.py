"""Omni request-local discrete denoising with DDUMM's explicit recompute path."""
import json

import torch
from dumm import generation_experiment028 as gen
from dumm.demo_028.schemas import Task028

from .native import extract_image


def encode(service, request, state):
    """Serialize the same single text turn as InferenceService028."""
    service._validate_common(request)
    params = request.params
    messages = service._ensure_system(request.messages)
    for message in messages:
        message["_demo_ordered"] = True
    messages = service._prepare_images(messages, source_min_pixels=params.source_min_pixels,
                                       source_max_pixels=params.source_max_pixels)
    prefix = gen.prepare_interleaved_prefix_028(
        service.dumm, messages, stream=gen.Stream028(Task028.T2I.value),
        text_block_size=params.block_size, **service._api_prefix_options(params, Task028.T2I))
    count = (params.height // 16) * (params.width // 16)
    limit = getattr(service.dumm.model.config, "max_position_embeddings", None)
    if limit and prefix.input_ids.shape[1] + count > limit:
        raise ValueError("U3 context budget exceeded")
    if prefix.source_insight_codes is not None:
        raise ValueError("U3 step execution accepts only text inputs")
    # DDUMM embeds token IDs inside its model. Present the discrete prefix
    # as [1, length, 1] to Omni and keep the unpadded mRoPE metadata by ID.
    state.prompt_embeds = prefix.input_ids.unsqueeze(-1)
    state.prompt_embeds_mask = torch.ones_like(prefix.input_ids, dtype=torch.bool)
    state.latents = prefix.input_ids.new_full((1, count), prefix.registry.mask_token_id, dtype=torch.long)
    state.timesteps = torch.arange(params.steps, device=state.latents.device)
    state.step_index = 0
    state.extra.update(prefix=prefix, params=params)


def _branch(model, states, current, branch, projection):
    # The upstream event builder accepts one row. Assemble its outputs along
    # the batch axis before the single model invocation for this CFG branch.
    prefixes = [state.extra["prefix"] for state in states]
    params = states[0].extra["params"]
    events = [gen._event_batch_028(prefix, row, role=gen.TokenRole028.IMAGE_TARGET,
                                  branch=branch, height=params.height, width=params.width)
              for prefix, row in zip(prefixes, current, strict=True)]
    ids = torch.cat([event[0] for event in events], dim=0)
    positions = torch.cat([event[1] for event in events], dim=1)
    metadata = {k: torch.cat([event[2][k] for event in events], dim=0) for k in gen.MAIN_META_KEYS_028}
    mask = gen.explicit_attention_mask_028(
        *(metadata[k] for k in gen.MAIN_META_KEYS_028), input_image_attention=model.input_image_attention)
    extras = {}
    for key in prefixes[0].model_inputs:
        values = [p.model_inputs[key] for p in prefixes]
        if all(v is None for v in values):
            continue
        if key == "input_insight_mask":
            values = [torch.nn.functional.pad(v, (0, ids.shape[1] - v.shape[1]), value=False) for v in values]
        extras[key] = torch.cat(values, dim=0)
    start = prefixes[0].input_ids.shape[1]
    if projection is None:
        indices = torch.arange(start, start + current.shape[1], device=ids.device)
        keep = indices.expand(len(states), -1).contiguous()
        metrics = {}
    else:
        _, counts, keep = projection
        metrics = dict(variant=_VARIANT, valid_positions=counts,
                       padding_positions=keep.numel() - sum(counts))
    logits = model(input_ids=ids, position_ids=positions, attention_mask=mask,
                   logits_to_keep=keep, **metadata, **extras).logits
    if logits.ndim != 3 or logits.shape[0] != len(states):
        raise RuntimeError("DDUMM did not return one logit grid per row")
    print("U3_BATCH " + json.dumps(dict(
        rows=ids.shape[0], request_ids=[s.request_id for s in states], steps=[s.step_index for s in states],
        branch=branch.name, prefix_tokens=start, input_shape=list(ids.shape), logits_shape=list(logits.shape), **metrics
    )), flush=True)
    if projection is not None:
        if logits.shape[1] != keep.shape[1]:
            raise RuntimeError("Unexpected batch projection width")
        return logits
    return logits if logits.shape[1] == current.shape[1] else logits.index_select(1, indices)


def _sample_group(model, states, current):
    if len(states) == 1 and _eligible(states[0]):
        return [_single(model, states[0], current)]
    params = states[0].extra["params"]
    scale = params.cfg_scale
    projection = _projection(states, current)
    branches = {b: _branch(model, states, current, b, projection)
                for b in gen.required_cfg_branches_028(scale, scale)}
    # Combine one row at a time to bound temporary full-vocabulary memory.
    # Forward is batched, but a row's confidence is never ranked against peers.
    predictions = []
    for row, state in enumerate(states):
        valid = current.shape[1] if projection is None else projection[1][row]
        logits = gen.combine_cfg_logits_028({k: v[row:row + 1, :valid] for k, v in branches.items()},
                                            g_text=scale, g_image=scale)
        sampled, probability = gen._sample_tokens_028(
            logits, registry=state.extra["prefix"].registry, role=gen.OutputRole028.IMAGE_SPAN,
            temperature=params.temperature, top_k=params.top_k, top_p=params.top_p)
        # All Bard token IDs fit exactly in float32. Omni slices the leading
        # dimension before handing this compact pair to step_scheduler.
        pair = torch.stack((sampled.float(), probability.float()), dim=-1)
        if projection is not None and valid < current.shape[1]:
            # Fill the original position grid before top-k to preserve tie order.
            target = pair.new_zeros((1, current.shape[1], 2))
            pair = target.index_copy_(1, projection[0][row, :valid], pair)
        predictions.append(pair)
        del logits
    return predictions


def predict(model, states, latents):
    groups = {}
    for index, state in enumerate(states):
        key = state.extra["prefix"].input_ids.shape[1]
        groups.setdefault(key, []).append(index)
    predictions = [None] * len(states)
    for rows in groups.values():
        current = latents if len(rows) == len(states) else torch.cat([latents[i:i + 1] for i in rows])
        group = _sample_group(model, [states[i] for i in rows], current)
        for row, pair in zip(rows, group, strict=True):
            predictions[row] = pair
    return torch.cat(predictions)


def advance(state, prediction):
    if _VARIANT in ("fixed", "output", "p0", "p1") and _eligible(state):
        return _advance_fixed(state, prediction)
    params = state.extra["params"]
    current = state.latents
    active = current == state.extra["prefix"].registry.mask_token_id
    count = gen._scheduled_image_transfer_count_028(
        int(active.sum().item()), step=state.step_index, total_steps=state.total_steps,
        schedule=params.mask_schedule, power=params.mask_schedule_power)
    confidence = prediction[..., 1].masked_fill(~active, -torch.inf)
    score = gen._image_choice_scores_028(confidence, active, noise=params.choice_noise,
                                         temperature=params.choice_temperature)
    transfer, _ = gen._select_image_transfers_028(
        confidence, active, scheduled_transfer_count=count, confidence_threshold=params.confidence_threshold,
        policy=params.confidence_policy, selection_score=score)
    state.latents = torch.where(transfer & active, prediction[..., 0].long(), current)
    state.step_index += 1


def decode(service, state):
    params = state.extra["params"]
    registry = state.extra["prefix"].registry
    ids = state.latents[0].tolist()
    if registry.mask_token_id in ids:
        raise RuntimeError("Incomplete DDUMM image after final denoising step")
    result = gen.ImageGenerationResult028(
        global_ids=ids, raw_ids=[v - registry.code_start_id for v in ids],
        height=params.height, width=params.width, requested_height=params.height, requested_width=params.width)
    if _eligible(state):
        from dumm.insighttok_codec import decode_raw_ids

        return decode_raw_ids(service.insighttok, result.raw_ids, result.height, result.width,
                              device=service.device).convert("RGB")
    response = service._image_result_response(Task028.T2I, result, prefix=Task028.T2I.value)
    return extract_image(service, response, params.width)

_VARIANT = 'p0'

# The singleton path follows output. Multi-row projection is local to each exact-prefix group.
def _eligible(state):
    p = state.extra["params"]
    return (p.width == p.height == 512 and p.steps == state.total_steps == 8
            and p.cfg_scale == 4 and p.temperature == 0 and p.choice_noise == "none"
            and p.choice_temperature == 0 and p.confidence_policy == "scheduled_topk"
            and p.mask_schedule == "cosine")


def _template(model, state, current, branch):
    # The token IDs in the image slice evolve, but the positional layout and visibility do not.
    prefix = state.extra["prefix"]
    p = state.extra["params"]
    cache = state.extra.setdefault("u3_templates", {})
    if branch not in cache:
        ids, positions, metadata = gen._event_batch_028(
            prefix, current[0], role=gen.TokenRole028.IMAGE_TARGET,
            branch=branch, height=p.height, width=p.width)
        mask = gen.explicit_attention_mask_028(
            *(metadata[k] for k in gen.MAIN_META_KEYS_028), input_image_attention=model.input_image_attention)
        extras = {}
        for k, v in prefix.model_inputs.items():
            if v is not None:
                if k == "input_insight_mask":
                    v = torch.nn.functional.pad(v, (0, ids.shape[1] - v.shape[1]), value=False)
                extras[k] = v
        cache[branch] = (ids, positions, metadata, mask, extras)
    ids, positions, metadata, mask, extras = cache[branch]
    start = prefix.input_ids.shape[1]
    ids[:, start:start + current.shape[1]].copy_(current)
    return ids, positions, metadata, mask, extras


def _single(model, state, current):
    p = state.extra["params"]
    prefix = state.extra["prefix"]
    start = prefix.input_ids.shape[1]
    pos = torch.arange(current.shape[1], device=current.device)
    if _VARIANT == "active":
        select = torch.where(current[0] == prefix.registry.mask_token_id)[0]
    elif _VARIANT in ("fixed", "output", "p0", "p1"):
        active = current[0] == prefix.registry.mask_token_id
        remaining = state.extra.get("u3_remaining", current.shape[1])
        # All active positions sort before all inactive ones; integer keys are unique.
        select = torch.where(active, pos, pos + pos.numel()).sort().values[:remaining]
    else:
        select = pos
    index = start + select
    keep = index.unsqueeze(0) if _VARIANT == "static" else index
    branches = {}
    for branch in gen.required_cfg_branches_028(p.cfg_scale, p.cfg_scale):
        ids, positions, metadata, mask, extras = _template(model, state, current, branch)
        logits = model(input_ids=ids, position_ids=positions, attention_mask=mask,
                       logits_to_keep=keep, **metadata, **extras).logits
        if logits.ndim != 3 or logits.shape[:2] != (1, select.numel()):
            raise RuntimeError("Unexpected U3 selected projection shape")
        branches[branch] = logits
        print("U3_BATCH " + json.dumps(dict(
            rows=1, request_ids=[state.request_id], steps=[state.step_index],
            branch=branch.name, prefix_tokens=start, input_shape=list(ids.shape),
            logits_shape=list(logits.shape), variant="output"
        )), flush=True)
    logits = gen.combine_cfg_logits_028(branches, g_text=p.cfg_scale, g_image=p.cfg_scale)
    sampled, prob = gen._sample_tokens_028(
        logits, registry=prefix.registry, role=gen.OutputRole028.IMAGE_SPAN,
        temperature=p.temperature, top_k=p.top_k, top_p=p.top_p)
    pair = torch.stack((sampled.float(), prob.float()), dim=-1)
    if _VARIANT in ("static", "index"):
        return pair
    # Preserve Omni's full request shape and the full-grid top-k tie order.
    full = pair.new_zeros((1, current.shape[1], 2))
    return full.index_copy_(1, select, pair)


def _advance_fixed(state, prediction):
    p = state.extra["params"]
    current = state.latents
    remaining = state.extra.get("u3_remaining", current.shape[1])
    count = gen._scheduled_image_transfer_count_028(
        remaining, step=state.step_index, total_steps=state.total_steps,
        schedule=p.mask_schedule, power=p.mask_schedule_power)
    active = current == state.extra["prefix"].registry.mask_token_id
    if count:
        ranked = prediction[..., 1].masked_fill(~active, -torch.inf)
        transfer = torch.zeros_like(active)
        transfer.scatter_(1, ranked.topk(count, dim=-1).indices, True)
        state.latents = torch.where(transfer & active, prediction[..., 0].long(), current)
    state.extra["u3_remaining"] = remaining - count
    state.step_index += 1


def _projection(states, current):
    # Each group already shares prefix length, not necessarily denoising step.
    if not 2 <= len(states) <= 4 or not all(_eligible(s) for s in states):
        return None
    if _VARIANT == "p0" and len({s.step_index for s in states}) != 1:
        return None
    mask_id = states[0].extra["prefix"].registry.mask_token_id
    if any(s.extra["prefix"].registry.mask_token_id != mask_id for s in states):
        return None
    n = current.shape[1]
    counts = [s.extra.get("u3_remaining", n) for s in states]
    if any(not 0 < k <= n for k in counts):
        return None
    width = max(counts)
    if _VARIANT == "p0" and min(counts) != width:
        return None
    start = states[0].extra["prefix"].input_ids.shape[1]
    positions = torch.arange(n, device=current.device)
    if min(counts) == n:
        selected = positions.expand(len(states), -1)
    else:
        # Active keys are [0,n); inactive keys sort after them. An inactive
        # padding slot projects its own in-bounds column and is never sampled.
        keys = torch.where(current == mask_id, positions, positions + n)
        ordered = keys.sort(dim=1).values[:, :width]
        selected = torch.where(ordered < n, ordered, ordered - n)
    return selected, counts, (selected + start).contiguous()
