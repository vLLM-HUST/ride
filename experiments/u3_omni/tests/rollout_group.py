"""Single-use uniform image rollout experiment for a frozen 028 policy.

Run in a dedicated process. Supply a reference sampler's adapter base, local
backend, segmentation function and CFG function. No server or scheduler runs
here. Timings include the prompt, sampling, decoding and segmentation.
The eight-anchor budget reproduces a diagnostic configuration, not the
training default. Explicit widths 2/4/8 batch attention and normalization.
The seven decoder projections and the output head keep one sequence per
GEMM. gate_shapes counts outer calls, gate_linear_shapes counts the actual
first gate's per-sequence linear inputs. Never deploy this helper.
"""

import hashlib
import json
import time
from collections import Counter
from contextlib import ExitStack, closing
from dataclasses import asdict
from types import SimpleNamespace
from unittest.mock import patch

import torch

from ride_u3_omni.native import load_service, make_request


def _digest(data):
    return hashlib.sha256(data).hexdigest()


def _evidence(output, specs, length, budget):
    trace = output.trace
    assert len(specs) == budget and output.image.size == (512, 512)
    checksums = {}
    for name, shape in (
        ("final_ids", (1024,)), ("reveal_step", (1024,)), ("step_top1_ids", (length, 1024)),
        ("rollout_token_logp", (1024,)), ("step_entropy", (length,)),
    ):
        value = getattr(trace, name)
        assert value.shape == shape and torch.isfinite(torch.as_tensor(value)).all()
        checksums[name] = _digest(value.tobytes())
    checksums["specs"] = _digest(json.dumps([asdict(s) for s in specs], sort_keys=True, default=int).encode())
    checksums["rgb"] = _digest(output.image.convert("RGB").tobytes())
    return checksums


def _batched_norm(single):
    # Flatten only the leading dimensions of a per-head normalization.
    def forward(x):
        return single(x.flatten(0, 1).unsqueeze(0)).view_as(x)
    return forward


def _rowwise(fn, observed):
    def forward(x):
        assert x.ndim == 3
        if x.size(0) == 1:
            if observed is not None:
                observed[tuple(x.shape)] += 1
            return fn(x)
        parts = []
        for row in x.split(1):
            if observed is not None:
                observed[tuple(row.shape)] += 1
            parts.append(fn(row))
        return torch.cat(parts, dim=0)
    return forward


def _direct_write(fn, observed):
    """Keep one sequence per GEMM and write each result directly to its output row."""
    module = fn.__self__
    if module.bias is not None or not module.weight.is_contiguous():
        raise RuntimeError("Expected contiguous, bias-free decoder weights")
    weight = module.weight.detach().t()

    def forward(x):
        batch, length, hidden = x.shape
        assert hidden == weight.shape[0] and x.dtype == weight.dtype
        if observed is not None:
            observed[1, length, hidden] += batch
        if batch == 1:
            return fn(x)
        output = x.new_empty((batch, length, weight.shape[1]))
        for src, dst in zip(x.unbind(0), output.unbind(0), strict=True):
            torch.mm(src, weight, out=dst)
        return output

    return forward


def _protect_linears(stack, model, gate, observed, direct=False):
    projections = []
    for layer in model.modules():
        if type(layer).__name__ == "BardVLTextDecoderLayer":
            attn, mlp = layer.self_attn, layer.mlp
            projections.extend((attn.q_proj, attn.k_proj, attn.v_proj, attn.o_proj,
                                mlp.gate_proj, mlp.up_proj, mlp.down_proj))
    assert len(projections) == len(set(projections)) == 36 * 7 and gate in projections
    wrap = _direct_write if direct else _rowwise
    for module in projections:
        if type(module) is not torch.nn.Linear or module.training or "forward" in vars(module):
            raise RuntimeError("Expected a fresh frozen dense projection")
        wrapped = wrap(module.forward, observed if module is gate else None)
        stack.enter_context(patch.object(module, "forward", wrapped))


def _candidate(stack, model, steps, start):
    head = model.lm_head
    assert head.bias is None and head.weight.shape == (168323, 4096)
    assert head.weight.dtype == torch.bfloat16 and head.weight.shape[0] - start == 16387

    def project(hidden):
        # Keep the tested GEMM row count and vocabulary tail, including 3 reserved rows.
        assert hidden.shape[1:] == (1024, 4096)
        weight = head.weight[start - 65536:]
        rows = [torch.nn.functional.linear(row, weight)[..., 65536:81920].contiguous()
                for row in hidden.split(1)]
        return rows[0] if len(rows) == 1 else torch.cat(rows, dim=0)

    if not steps._install_qk(model):
        raise RuntimeError("Unexpected Q/K layout")
    stack.callback(delattr, model, "_ride_qk_scope")
    for module in model.modules():
        if type(module).__name__ == "BardVLTextDecoderLayer":
            for norm in (module.self_attn.q_norm, module.self_attn.k_norm):
                # _install_qk only accepts norms without an instance override.
                stack.callback(delattr, norm, "forward")
                norm.forward = _batched_norm(norm.forward)
    stack.enter_context(patch.object(head, "forward", project))


def _inputs(steps, model, state, current, branch):
    rows = len(current)
    key = (branch, rows)
    cache = state.extra.setdefault("group_inputs", {})
    start = state.extra["prefix"].input_ids.size(1)
    if key not in cache:
        ids, pos, meta, mask, extra = steps._template(model, state, current[:1], branch)
        keep = torch.arange(start, start + 1024, device=ids.device)[None]
        fields = dict(input_ids=ids, position_ids=pos, attention_mask=mask, logits_to_keep=keep,
                      **{k: meta[k] for k in steps.gen.MAIN_META_KEYS_028}, **extra)
        cache[key] = {k: torch.cat([v] * rows, dim=1 if k == "position_ids" else 0)
                      for k, v in fields.items()}
    fields = cache[key]
    fields["input_ids"][:, start:start + 1024].copy_(current)
    return fields


def compare_group(prompt, seeds, adapter_type, backend_type, build_specs, guidance, *,
                  batches=(1,), num_steps=32, budget=8, direct_order=()):
    """Emit one record per arm, then reject any disagreement with serial native.

    With batches=(8,), direct_order selects repeated B8 trials in the given
    order. False uses row concatenation and True uses direct writes.
    """
    if not __debug__:
        raise RuntimeError("Assertions must be enabled")
    seeds, batches = tuple(seeds), tuple(batches)
    assert len(seeds) == len(set(seeds)) == 8
    # Leave room for the reference sampler's per-seed generator offset.
    assert all(type(s) is int and 0 <= s <= 2**64 - 1 - 10007 for s in seeds)
    assert batches and len(set(batches)) == len(batches)
    assert all(type(b) is int and b in (1, 2, 4, 8) for b in batches)
    assert num_steps in (8, 16, 32, 64) and 1 <= budget <= num_steps
    direct_order = tuple(direct_order)
    if direct_order:
        assert batches == (8,) and all(type(flag) is bool for flag in direct_order)
        batches = (8,) * len(direct_order)
    with closing(load_service()) as service, torch.inference_mode(), ExitStack() as stack:
        from dumm.insighttok_codec import decode_raw_ids
        from ride_u3_omni import steps

        model, gen = service.dumm.model, steps.gen
        assert not model.training
        registry = model.registry
        start = registry.code_start_id
        assert registry.codebook_size == 16384

        class Adapter(adapter_type):
            supports_batched_canvas = True
            spec = SimpleNamespace(model_name="U3", resolution=512, num_image_tokens=1024)

            def __init__(self, native):
                self.native = native
                self.state = None
                self.first = None

            def prepare_prompt(self, text, *, resolution=512):
                assert self.state is None and text == prompt and resolution == 512
                req = make_request(service, text, 512, 42, num_steps)
                self.state = SimpleNamespace(extra={}, request_id="group", total_steps=num_steps, prompt=text)
                steps.encode(service, req, self.state)
                prefix = self.state.extra["prefix"]
                assert prefix.registry.code_start_id == start and prefix.source_insight_codes is None
                return self.state

            def decode_codes(self, codes):
                return decode_raw_ids(service.insighttok, codes.tolist(), 512, 512, device=service.device)

            def branch(self, current, branch):
                if self.native:
                    logits = gen.forward_event_logits_028(
                        service.dumm, self.state.extra["prefix"], current,
                        role=gen.TokenRole028.IMAGE_TARGET, branch=branch, height=512, width=512)
                    return logits[..., start:start + 16384].contiguous()
                fields = _inputs(steps, model, self.state, current, branch)
                counts = {32: 0, 8: 0, "length": fields["input_ids"].numel()}
                scope = model._ride_qk_scope
                token = scope.set(counts)
                try:
                    result = model(**fields).logits
                    assert counts[32] == counts[8] == 36
                    return result
                finally:
                    scope.reset(token)
                    counts.clear()

            def forward_guided_logits(self, prepared, *, canvas_codes, mask_flags, cfg_scale, detach_uncond):
                assert prepared is self.state and cfg_scale == 4 and detach_uncond
                shared = not self.native and bool(mask_flags.all())
                if not shared or self.first is None:
                    current = torch.where(mask_flags, registry.mask_token_id, canvas_codes + start).view(-1, 1024)
                    current = (current[:1] if shared else current).to(service.device)
                    full = self.branch(current, gen.CFGBranch028.FULL)
                    null = self.branch(current, gen.CFGBranch028.UNCONDITIONAL)
                    logits = guidance(full, null, cfg_scale=cfg_scale)
                    assert logits.shape == (len(current), 1024, 16384) and logits.device.type == "npu"
                    if shared:
                        self.first = logits
                else:
                    logits = self.first
                if mask_flags.ndim == 1:
                    return logits[0]
                return logits.expand(len(mask_flags), -1, -1).contiguous()

        gate = next(m.gate_proj for m in model.modules() if type(m).__name__ == "BardVLTextMLP")
        shapes, linear_shapes = Counter(), Counter()

        def watch(_, args):
            shape = tuple(args[0].shape)
            shapes[shape] += 1
            # Unpatched nn.Linear calls its original forward on the outer input.
            if width is None or width == 1:
                linear_shapes[shape] += 1

        stack.callback(gate.register_forward_pre_hook(watch).remove)
        records = []
        for index, width in enumerate((None, *batches)):
            direct = direct_order[index - 1] if index and direct_order else False
            if index == 1:
                _candidate(stack, model, steps, start)
            size = width or 1
            protected = ExitStack()
            stack.callback(protected.close)
            if size > 1:
                _protect_linears(protected, model, gate, linear_shapes, direct)
            # Untimed shape warmup. The actual sampler gets a fresh adapter.
            warm = Adapter(width is None)
            state = warm.prepare_prompt(prompt)
            codes = torch.zeros(size, 1024, dtype=torch.long)
            mask = torch.ones_like(codes, dtype=torch.bool)
            for _ in range(2):
                warm.forward_guided_logits(state, canvas_codes=codes, mask_flags=mask,
                                           cfg_scale=4, detach_uncond=True)
                mask[:, 0] = False
            warm.decode_codes(codes[0])
            del warm, state
            shapes.clear()
            linear_shapes.clear()
            adapter = Adapter(width is None)
            backend = backend_type(adapter)
            torch.npu.synchronize()
            torch.npu.reset_peak_memory_stats()
            begin = time.perf_counter()
            outputs = backend.rollout_batch(
                [prompt] * 8, seeds=list(seeds), rollout_micro_bs=size, num_steps=num_steps,
                cfg_scale=4., temperature=1., schedule="uniform", record_step_top1=True,
                record_step_entropy=True, decode_images=True)
            segments = [build_specs(o.trace, budget_k=budget) for o in outputs]
            torch.npu.synchronize()
            seconds = time.perf_counter() - begin
            peak = torch.npu.max_memory_allocated()
            length = adapter.state.extra["prefix"].input_ids.size(1) + 1025
            expected = Counter({(size, length, 4096): 2 * (num_steps - int(width is not None)) * (8 // size)})
            if width is not None:
                expected[1, length, 4096] += 2
            assert shapes == expected and len(outputs) == 8, shapes
            digests = [_evidence(o, s, num_steps, budget) for o, s in zip(outputs, segments, strict=True)]
            gate_shapes = list(shapes.items())
            gate_linear_shapes = list(linear_shapes.items())
            assert linear_shapes == Counter({(1, length, 4096): sum(k[0] * v for k, v in shapes.items())})
            if width is None:
                # Replay identical second-step inputs outside the measured region.
                canvas = torch.stack([torch.as_tensor(o.trace.final_ids).long() for o in outputs])
                flags = torch.stack([torch.as_tensor(o.trace.reveal_step) > 0 for o in outputs])
                baseline, reference = digests, []
            max_error = 0.
            for offset in range(0, 8, size):
                sl = slice(offset, offset + size)
                guided = adapter.forward_guided_logits(
                    adapter.state, canvas_codes=canvas[sl], mask_flags=flags[sl],
                    cfg_scale=4., detach_uncond=True)
                for row, scores in enumerate(guided):
                    actual = scores.contiguous().cpu()
                    assert torch.isfinite(actual).all(), "Non-finite second-step logits"
                    if width is None:
                        reference.append(actual)
                    else:
                        delta = actual.float() - reference[offset + row].float()
                        max_error = max(max_error, float(delta.abs().max()))
                        del delta
                    digests[offset + row]["second_logits"] = _digest(actual.view(torch.uint8).numpy().tobytes())
                del guided, scores
            diff = [(i, k) for i, d in enumerate(digests) for k, v in d.items() if v != baseline[i][k]]
            distinct = len({d["final_ids"] for d in digests})
            if distinct != 8:
                diff.append(("group", "duplicate_final_ids"))
            arm = "native" if width is None else f"B{size}"
            result = dict(arm=arm + ("-direct" if direct else ""), prompt_sha256=_digest(prompt.encode()),
                          seeds=seeds, steps=num_steps, budget=budget, seconds=seconds, peak_bytes=peak,
                          gate_shapes=gate_shapes, gate_linear_shapes=gate_linear_shapes,
                          rowwise_decoder_projections=7 if size > 1 else 0,
                          second_max_error=max_error, distinct=distinct,
                          digests=digests, differences=diff)
            print("ROLLOUT_GROUP", json.dumps(result, allow_nan=False), flush=True)
            records.append(result)
            protected.close()
            del adapter, backend, outputs, segments
        failed = [record["arm"] for record in records if record["differences"]]
        if failed:
            raise AssertionError(f"Rollout mismatch in {failed}")
        return records
