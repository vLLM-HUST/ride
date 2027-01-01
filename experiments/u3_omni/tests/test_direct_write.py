"""Unit checks for the isolated B8 experiment, without a checkpoint or device."""
from collections import Counter
from contextlib import ExitStack
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import torch

import rollout_group as group


def projection():
    return torch.nn.Linear(5, 7, bias=False, device="meta", dtype=torch.bfloat16).eval()


class TestDirectWrite(unittest.TestCase):
    def test_native_single_and_disjoint_batched_destinations(self):
        module = projection()
        observed = Counter()
        write = group._direct_write(module.forward, observed)
        x = module.weight.new_empty((8, 11, 5))
        with patch.object(torch, "mm", wraps=torch.mm) as mm:
            self.assertEqual(write(x[:1]).shape, (1, 11, 7))
            mm.assert_not_called()
            y = write(x)
        self.assertEqual(y.shape, (8, 11, 7))
        self.assertEqual(mm.call_count, 8)
        self.assertEqual(observed, Counter({(1, 11, 5): 9}))
        for i, call in enumerate(mm.call_args_list):
            self.assertEqual(call.args[0].shape, (11, 5))
            self.assertEqual(call.args[1].shape, (5, 7))
            dst = call.kwargs["out"]
            self.assertIs(dst._base, y)
            self.assertEqual(dst.storage_offset(), i * 11 * 7)

    def test_invalid_projections(self):
        with self.assertRaises(RuntimeError):
            group._direct_write(torch.nn.Linear(5, 7, device="meta").forward, None)
        module = projection()
        module.weight = torch.nn.Parameter(module.weight.t())
        with self.assertRaises(RuntimeError):
            group._direct_write(module.forward, None)

    def test_bad_orders_fail_before_model_load(self):
        with patch.object(group, "load_service") as load:
            for widths, order in [((1,), (True,)), ((4, 8), (False,)), ((8,), (1,)), ((8,), ("0",))]:
                with self.assertRaises(AssertionError):
                    group.compare_group("test", range(8), None, None, None, None,
                                        batches=widths, direct_order=order)
            load.assert_not_called()

    def test_restore_between_trials(self):
        layer = type("BardVLTextDecoderLayer", (), {})
        layers = [layer() for _ in range(36)]
        for item in layers:
            item.self_attn = SimpleNamespace(q_proj=projection(), k_proj=projection(),
                                             v_proj=projection(), o_proj=projection())
            item.mlp = SimpleNamespace(gate_proj=projection(), up_proj=projection(), down_proj=projection())
        gate = layers[0].mlp.gate_proj
        model = SimpleNamespace(modules=lambda: iter(layers))
        for direct in (False, True, True, False, False, True):
            observed = Counter()
            with ExitStack() as stack, patch.object(torch, "mm", wraps=torch.mm) as mm:
                group._protect_linears(stack, model, gate, observed, direct)
                gate(gate.weight.new_empty((8, 11, 5)))
                self.assertEqual(mm.call_count, 8 if direct else 0)
                self.assertEqual(observed, Counter({(1, 11, 5): 8}))
            for item in layers:
                for part in (item.self_attn, item.mlp):
                    self.assertTrue(all("forward" not in vars(m) for m in vars(part).values()))
