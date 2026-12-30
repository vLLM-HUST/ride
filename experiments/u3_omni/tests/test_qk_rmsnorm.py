"""CPU safety tests. Simulate device metadata and the native kernel, not its accuracy."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext, redirect_stdout
from contextvars import copy_context
import importlib.util
import io
import json
from pathlib import Path
import sys
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock, patch

import torch


def load(name):
    path = Path(__file__).resolve().parents[1] / "ride_u3_omni" / (name + ".py")
    spec = importlib.util.spec_from_file_location("sample." + name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Device:
    type = "npu"

    def __hash__(self):
        return hash(torch.device("cpu"))

    def __eq__(self, other):
        return isinstance(other, Device) or other == torch.device("cpu")


class SimulatedParameter(torch.nn.Parameter):
    @property
    def device(self):
        return Device()


class BardVLTextRMSNorm(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.weight = SimulatedParameter(torch.full((128,), 2., dtype=torch.bfloat16))
        self.variance_epsilon = 1.e-6
        self.original_calls = 0

    def forward(self, hidden_states):
        self.original_calls += 1
        return hidden_states


class BardVLTextAttention(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.q_norm = BardVLTextRMSNorm()
        self.k_norm = BardVLTextRMSNorm()


class _PostRoPEQKCapture028:
    def __init__(self, attention):
        self.q_handle = attention.q_norm.register_forward_hook(self._capture_query)
        self.k_handle = attention.k_norm.register_forward_hook(self._capture_key)
        self.values = []

    def _capture_query(self, module, args, output):
        self.values.append(("q", float(output.flatten()[0])))

    def _capture_key(self, module, args, output):
        self.values.append(("k", float(output.flatten()[0])))


class BardVLTextDecoderLayer(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.self_attn = BardVLTextAttention()
        self._detail_qk_capture_028 = _PostRoPEQKCapture028(self.self_attn)


def data(length, heads=32, batch=1, dtype=torch.bfloat16):
    return torch.ones(128, dtype=dtype).expand(batch, length, heads, 128)


class Experiment028Model(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.layers = torch.nn.ModuleList([BardVLTextDecoderLayer() for _ in range(36)])
        self.eval()
        self.during = None

    def forward(self, input_ids, logits_to_keep, **kwargs):
        if self.during:
            self.during()
        for layer in self.layers:
            att = layer.self_attn
            att.q_norm(data(input_ids.shape[1]))
            att.k_norm(data(input_ids.shape[1], 8))
        return NS(logits=torch.zeros((1, logits_to_keep.numel(), 4)))


class TestQK(unittest.TestCase):
    def setUp(self):
        self.model = Experiment028Model()
        self.ones = set()

        def kernel(x, ones, *, epsilon):
            self.assertEqual(epsilon, 1.e-6)
            self.assertTrue(torch.equal(ones, torch.ones_like(ones)))
            self.ones.add(ones.data_ptr())
            return x, None

        self.service = NS(dumm=NS(model=self.model), close=Mock())
        generation = NS(required_cfg_branches_028=lambda *_: [type(n, (), {"name": n})() for n in ("F", "U")],
                        OutputRole028=NS(IMAGE_SPAN="image"),
                        combine_cfg_logits_028=lambda b, **_: next(iter(b.values())),
                        _sample_tokens_028=lambda logits, **_: (logits[..., 0], logits[..., 1]))
        stubs = {
            "torch_npu": NS(npu_rms_norm=kernel),
            "dumm": NS(generation_experiment028=generation),
            "dumm.demo_028.schemas": NS(Task028=object),
            "sample.native": NS(extract_image=None, generate=None, load_service=lambda: self.service, make_request=None),
            "vllm.utils.torch_utils": NS(set_default_torch_dtype=nullcontext),
            "vllm_omni.diffusion.data": NS(DiffusionOutput=None),
        }
        env = patch.dict(sys.modules, stubs)
        env.start()
        self.addCleanup(env.stop)
        self.steps = load("steps")
        sys.modules["sample.steps"] = self.steps
        self.pipeline = load("pipeline")
        self.steps._template = lambda m, s, x, b: (torch.zeros(1, self.prefix + 1025), None, {}, None, {})
        self.norm = self.model.layers[0].self_attn.q_norm
        self.params = NS(width=512, height=512, steps=8, cfg_scale=4, temperature=0,
                         choice_noise="none", choice_temperature=0, confidence_policy="scheduled_topk",
                         mask_schedule="cosine", top_k=0, top_p=1.)
        self.prefix = 32

    def predict(self, length=32):
        self.prefix = length
        prefix = NS(input_ids=torch.zeros(1, length), registry=NS(mask_token_id=-1))
        state = NS(request_id="x", total_steps=8, step_index=0, extra=dict(params=self.params, prefix=prefix))
        log = io.StringIO()
        with torch.inference_mode(), redirect_stdout(log):
            self.steps.predict(self.model, [state], torch.full((1, 1024), -1))
        return [(r["q_norm"], r["k_norm"]) for r in
                [json.loads(line.split(" ", 1)[1]) for line in log.getvalue().splitlines()]]

    def test_install_on_load_and_preserve_identity_parameters_state_and_hooks(self):
        original = dict(self.model.named_parameters())
        before = {k: v.clone() for k, v in self.model.state_dict().items()}
        cfg = NS(enable_cpu_offload=False, enable_layerwise_offload=False, cache_backend=None, quantization_config=None)
        pipeline = self.pipeline.RideU3Pipeline(od_config=cfg)
        self.assertEqual(pipeline.load_weights([]), set())
        self.assertIs(self.norm, self.model.layers[0].self_attn.q_norm)
        self.assertFalse(self.steps._install_qk(self.model))
        for length in (32, 11, 53):
            self.assertEqual(self.predict(length), [(36, 36)] * 2)
        self.assertEqual(len(self.ones), 1)
        capture = self.model.layers[0]._detail_qk_capture_028
        self.assertEqual(capture.values, [("q", 2.), ("k", 2.)] * 6)
        self.assertEqual(self.norm.original_calls, 0)
        self.assertEqual(set(before), set(self.model.state_dict()))
        for k, v in self.model.named_parameters():
            self.assertIs(v, original[k])
            self.assertTrue(torch.equal(v, before[k]))
        with torch.inference_mode():
            self.norm(data(1057))
        self.assertEqual(capture.values[-1], ("q", 1.))
        self.assertEqual(self.norm.original_calls, 1)

    def test_unknown_hook_or_nonstandard_type_declines_all_layers(self):
        foreign = self.model.layers[-1].self_attn.k_norm
        with foreign.register_forward_hook(lambda *_: None):
            self.assertFalse(self.steps._install_qk(self.model))
        with foreign.register_forward_pre_hook(lambda *_: None):
            self.assertFalse(self.steps._install_qk(self.model))
        self.model.layers[-1].self_attn.k_norm = torch.nn.Identity()
        self.assertFalse(self.steps._install_qk(self.model))
        self.assertNotIn("forward", vars(self.norm))
        self.assertFalse(hasattr(self.model, "_ride_qk_scope"))

    def test_exception_thread_other_model_and_copied_context(self):
        self.assertTrue(self.steps._install_qk(self.model))
        other = Experiment028Model()
        self.assertTrue(self.steps._install_qk(other))
        copies = []

        def check_scope():
            self.assertTrue(self.model._ride_qk_scope.get())
            self.assertFalse(other._ride_qk_scope.get())
            with ThreadPoolExecutor(max_workers=1) as pool:
                self.assertFalse(pool.submit(self.model._ride_qk_scope.get).result())
            copies.append(copy_context())
            raise ValueError("forward failed")

        self.model.during = check_scope
        with self.assertRaisesRegex(ValueError, "forward failed"):
            self.predict()
        self.assertFalse(self.model._ride_qk_scope.get())
        self.assertFalse(copies[0].run(self.model._ride_qk_scope.get))

    def test_multirow_does_not_enter_singleton(self):
        self.assertTrue(self.steps._install_qk(self.model))
        prefix = NS(input_ids=torch.zeros(1, 32), registry=NS(mask_token_id=-1))
        states = [NS(request_id=str(i), total_steps=8, step_index=0, extra=dict(params=self.params, prefix=prefix))
                  for i in range(2)]
        with patch.object(self.steps, "_branch", lambda *args: torch.zeros(2, 1024, 4)), patch.object(
                self.steps, "_single", side_effect=AssertionError("unexpected singleton")):
            self.assertEqual(self.steps.predict(self.model, states, torch.full((2, 1024), -1)).shape, (2, 1024, 2))
        self.assertFalse(self.model._ride_qk_scope.get())
        self.assertFalse(self.ones)

    def test_policy_fallback(self):
        self.assertTrue(self.steps._install_qk(self.model))
        for obj, field, value in [(self.steps, "_VARIANT", "p1"), (self.params, "temperature", 1),
                                  (self.params, "width", 1024), (self.params, "steps", 6)]:
            with patch.object(obj, field, value), patch.object(self.steps, "_branch",
                    lambda *args: torch.zeros(1, 1024, 4)):
                self.assertEqual(self.predict(), [(0, 0)] * 2 if field == "_VARIANT" else [])
        self.assertEqual(self.norm.original_calls, 2)
        before = self.norm.original_calls
        scope = self.model._ride_qk_scope
        token = scope.set({32: 0, 8: 0, "length": 1057})
        try:
            with torch.inference_mode():
                for x in (data(1056), data(1057, batch=2), data(1057, dtype=torch.float16)):
                    self.assertIs(self.norm(x), x)
                self.norm.train()
                self.norm(data(1057))
                self.norm.eval()
            self.norm(data(1057))
            self.assertEqual(self.norm.original_calls - before, 5)
        finally:
            scope.reset(token)

if __name__ == "__main__":
    unittest.main()
