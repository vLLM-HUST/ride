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


def _branch(model, states, current, branch):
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
    indices = torch.arange(start, start + current.shape[1], device=ids.device)
    logits = model(input_ids=ids, position_ids=positions, attention_mask=mask,
                   logits_to_keep=indices.expand(len(states), -1).contiguous(), **metadata, **extras).logits
    if logits.ndim != 3 or logits.shape[0] != len(states):
        raise RuntimeError("DDUMM did not return one logit grid per row")
    print("U3_BATCH " + json.dumps(dict(
        rows=ids.shape[0], request_ids=[s.request_id for s in states], steps=[s.step_index for s in states],
        branch=branch.name, prefix_tokens=start, input_shape=list(ids.shape), logits_shape=list(logits.shape)
    )), flush=True)
    return logits if logits.shape[1] == current.shape[1] else logits.index_select(1, indices)


def _sample_group(model, states, current):
    params = states[0].extra["params"]
    scale = params.cfg_scale
    branches = {b: _branch(model, states, current, b)
                for b in gen.required_cfg_branches_028(scale, scale)}
    # Combine one row at a time to bound temporary full-vocabulary memory.
    # Forward is batched, but a row's confidence is never ranked against peers.
    predictions = []
    for row, state in enumerate(states):
        logits = gen.combine_cfg_logits_028({k: v[row:row + 1] for k, v in branches.items()},
                                            g_text=scale, g_image=scale)
        sampled, probability = gen._sample_tokens_028(
            logits, registry=state.extra["prefix"].registry, role=gen.OutputRole028.IMAGE_SPAN,
            temperature=params.temperature, top_k=params.top_k, top_p=params.top_p)
        # All Bard token IDs fit exactly in float32. Omni slices the leading
        # dimension before handing this compact pair to step_scheduler.
        predictions.append(torch.stack((sampled.float(), probability.float()), dim=-1))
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
    response = service._image_result_response(Task028.T2I, result, prefix=Task028.T2I.value)
    return extract_image(service, response, params.width)
