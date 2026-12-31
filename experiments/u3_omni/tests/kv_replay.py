"""Isolated serial 910B2 replay. Never install these hooks in a shared service."""

import json
import io
import time
import base64
import hashlib
from collections import Counter
from types import SimpleNamespace
from unittest.mock import patch

import torch

from ride_u3_omni.native import load_service, make_request


def _sample_image(gen, outputs, registry, p):
    # Slice only after both full-size projections. Preserve both BF16 products
    # and their BF16 sum; no FP32 accumulation or fused multiply-add here.
    role = gen.OutputRole028.IMAGE_SPAN
    span = gen._sampling_candidates_028(registry, role, 168323, None, ())
    assert isinstance(span, slice) and span.step in (None, 1)
    assert 0 <= span.start < span.stop <= 168323 and span.stop - span.start == 16384
    assert p.temperature == 0 and p.cfg_scale == 4 and len(outputs) == 2
    guided = gen.combine_cfg_logits_028(
        {b: v[..., span] for b, v in outputs.items()},
        g_text=p.cfg_scale,
        g_image=p.cfg_scale,
    )
    flat = guided.float().reshape(-1, 16384)
    local = flat.argmax(-1, keepdim=True)
    confidence = torch.softmax(flat, -1).gather(-1, local)
    shape = guided.shape[:-1]
    return (local + span.start).view(shape), confidence.view(shape)


def _build(service, hits, mode):
    from ride_u3_omni import steps

    assert __debug__ and mode in ("kvselect", "cfgfix", "fused", "both")
    fused = mode in ("fused", "both")
    reduced = mode in ("cfgfix", "both")
    resident = service.dumm.model
    if fused and not hasattr(resident, "_ride_qk_scope"):
        if not steps._install_qk(resident):
            raise RuntimeError("Unexpected DDUMM 028 Q/K layout")
    gen = steps.gen

    def single(model, state, current):
        assert (
            state.extra.get("u3_remaining", 1024)
            == (1024, 1004, 945, 850, 722, 567, 390, 198)[state.step_index]
        )
        if not fused:
            return predict(model, state, current, None)
        scope = model._ride_qk_scope
        counts = {32: 0, 8: 0, "length": -1}
        token = scope.set(counts)
        try:
            result = predict(model, state, current, counts)
            assert counts[32] == counts[8] == 72, counts
            hits["q_norm"] += counts[32]
            hits["k_norm"] += counts[8]
            return result
        finally:
            counts.clear()
            scope.reset(token)

    def predict(model, state, current, counts):
        assert (
            model is service.dumm.model
            and steps._eligible(state)
            and current.shape == (1, 1024)
        )
        ex = state.extra
        p = ex["params"]
        prefix = ex["prefix"]
        if state.step_index == 0:
            ex["u3_kv"] = gen.GenerationKVCache028(service.dumm, debug_validation=True)
            ex["u3_inputs"] = {}
        cache = ex["u3_kv"]
        inputs = ex["u3_inputs"]
        pos = torch.arange(1024, device=current.device)
        active = current[0] == prefix.registry.mask_token_id
        n = ex.get("u3_remaining", 1024)
        select = torch.where(active, pos, pos + 1024).sort().values[:n]
        outputs = {}
        for branch in gen.required_cfg_branches_028(p.cfg_scale, p.cfg_scale):
            if counts is not None:
                counts["length"] = (
                    1026 if branch == gen.CFGBranch028.UNCONDITIONAL else 1025
                )
            if state.step_index == 0:
                # Capture DDUMM’s native target layout once per branch. Never share it across requests.
                def record(m, args, kwargs):
                    if (
                        kwargs.get("past_key_values") is None
                        or kwargs.get("use_cache") is not False
                        or "logits_to_keep" not in kwargs
                    ):
                        return
                    ix = kwargs["logits_to_keep"]
                    if ix.shape != (1, 1024):
                        return
                    assert not args and branch not in inputs
                    offset = 1 if branch == gen.CFGBranch028.UNCONDITIONAL else 0
                    assert torch.equal(ix, (pos + offset).view(1, -1))
                    assert torch.equal(
                        kwargs["input_ids"][:, offset : offset + 1024], current
                    )
                    inputs[branch] = (
                        dict(kwargs),
                        offset,
                        kwargs["past_key_values"].get_seq_length(),
                    )

                handle = model.register_forward_pre_hook(record, with_kwargs=True)
                try:
                    out = gen.forward_event_logits_028(
                        service.dumm,
                        prefix,
                        current,
                        role=gen.TokenRole028.IMAGE_TARGET,
                        branch=branch,
                        height=p.height,
                        width=p.width,
                        kv_cache=cache,
                    )
                finally:
                    handle.remove()
                assert branch in inputs
                hits["capture"] += 1
            else:
                # Only image tokens change. Recompute every target and retain just the active output rows.
                args, offset, length = inputs[branch]
                args["input_ids"][:, offset : offset + 1024].copy_(current)
                assert args["past_key_values"].get_seq_length() == length
                out = model(
                    **{**args, "logits_to_keep": (select + offset).view(1, -1)}
                ).logits
                assert args["past_key_values"].get_seq_length() == length
                hits["reuse"] += 1
            assert out.shape == (1, select.numel(), 168323)
            outputs[branch] = out
            print(
                "U3_BATCH "
                + json.dumps(
                    dict(
                        rows=1,
                        request_ids=[state.request_id],
                        steps=[state.step_index],
                        branch=branch.name,
                        prefix_tokens=prefix.input_ids.shape[1],
                        input_shape=list(inputs[branch][0]["input_ids"].shape),
                        logits_shape=list(out.shape),
                        variant=mode,
                    )
                ),
                flush=True,
            )
        if reduced:
            sampled, prob = _sample_image(gen, outputs, prefix.registry, p)
            hits["cfg"] += 1
        else:
            logits = gen.combine_cfg_logits_028(
                outputs, g_text=p.cfg_scale, g_image=p.cfg_scale
            )
            sampled, prob = gen._sample_tokens_028(
                logits,
                registry=prefix.registry,
                role=gen.OutputRole028.IMAGE_SPAN,
                temperature=p.temperature,
                top_k=p.top_k,
                top_p=p.top_p,
            )
        pair = torch.stack((sampled.float(), prob.float()), dim=-1)
        return pair.new_zeros((1, 1024, 2)).index_copy_(1, select, pair)

    return single


def _run(service, prompt, index, arm):
    from ride_u3_omni import steps

    hits = Counter()
    state = SimpleNamespace(request_id=f"replay-{index}-{arm}", extra={}, total_steps=8)
    snapshots = []
    with patch.object(steps, "_single", _build(service, hits, arm)):
        torch.npu.synchronize()
        start = time.perf_counter()
        steps.encode(service, make_request(service, prompt, 512, 42, 8), state)
        for i in range(8):
            assert state.step_index == i
            pred = steps.predict(service.dumm.model, [state], state.latents)
            steps.advance(state, pred)
            snapshots.append(state.latents.clone())
            del pred
        image = steps.decode(service, state)
        buf = io.BytesIO()
        image.save(buf, format="PNG")
        encoded = base64.b64encode(buf.getvalue())
        torch.npu.synchronize()
        elapsed = time.perf_counter() - start
    assert encoded and image.size == (512, 512) and image.mode == "RGB"
    expected = Counter(capture=2, reuse=14)
    if arm in ("both", "cfgfix"):
        expected.update(cfg=8)
    if arm in ("both", "fused"):
        expected.update(q_norm=576, k_norm=576)
    assert hits == expected
    return dict(
        i=index,
        arm=arm,
        seconds=elapsed,
        hits=hits,
        rgb=hashlib.sha256(image.tobytes()).hexdigest(),
        grids=[
            hashlib.sha256(
                v.cpu().numpy().astype("<i8", copy=False).tobytes()
            ).hexdigest()
            for v in snapshots
        ],
    )


@torch.inference_mode()
def replay(prompts):
    """Run in a fresh process, with a private model. The caller supplies 80 ordered prompts."""
    if not __debug__ or len(prompts) != 80:
        raise ValueError("Requires assertions and the ordered 80-prompt workload")
    service = load_service()
    try:
        for i in range(-1, 80):
            arms = ("kvselect", "both")
            rows = [
                _run(service, prompts[max(i, 0)], i, a)
                for a in (arms if i % 2 == 0 else arms[::-1])
            ]
            assert (
                rows[0]["rgb"] == rows[1]["rgb"]
                and rows[0]["grids"] == rows[1]["grids"]
            )
            for row in rows:
                print("U3_REPLAY " + json.dumps(row), flush=True)
    finally:
        service.close()
