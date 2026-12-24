import unittest
from examples.r12_shadow import effects
from examples.r12_controller import ramp_c24


class Replay(unittest.TestCase):
    def test_distinct_effects(self):
        self.assertEqual(ramp_c24().gate.slots, 6)
        a = [0, 1, 98, "other_request", 2, 2, 0., 1., 0., 0.]
        b = [0, 1, 99, "unseen", 2, 2, 1., 3., 0., 0.]
        m = dict(extra_other_request=1, retained_extra_other_request=1,
                 extra_unseen=1, retained_extra_unseen=1, delta_2_kept_2=1)
        result = effects([a, b], m, 1)
        self.assertEqual((result["responsive"], result["both"], result["rows"],
                          result["retained_foreign_responsive"], result["changed"]), (2, 1, 1, 1, 0))
        for pair in ([a], [a, a], [a, b[:-1] + [2.]], [a, b[:2] + [100] + b[3:]],
                     [a, b[:-1] + [float("nan")]]):
            with self.assertRaises(ValueError):
                effects(pair, m, 1)
        with self.assertRaises(ValueError):
            effects([a, b], dict(m, extra_unseen=2), 1)

    def test_sealed_positions_use_extent_schema(self):
        import gzip
        import hashlib
        import json
        from pathlib import Path
        import tempfile
        from examples.r12_shadow import verify

        common = dict(formal=False, release_authorized=False, clock_eligible=False,
                      denominator_certified=False, source="s", audit="a")
        prod = dict(retained=51200, waves=1, producer_request_slots=1, consuming_rows=1,
                    retained_first_drafts=1, retained_second_drafts=1)
        metrics = dict(paged=2, uncached=0, delta_0=0, delta_1=1, delta_2=0, delta_1_kept_2=1,
                       extra_other_request=1, retained_extra_other_request=1)
        pair = dict(matches=200, prefix=[256]*200)
        outputs = dict(common, pairs=[pair]*3, source="a")
        data = gzip.compress(b'[0,0,4,"other_request",2,1,0.0,1.0,0.0,0.0]\n')
        item = dict(metrics=metrics, kv_payload_verified=False, precision_impact=None,
                    paired=hashlib.sha256(data).hexdigest(),
                    closure_rejected="The second MTP step does not extend the same actual prefix once")
        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            binding = json.dumps(dict(common, rounds=[prod]*3)).encode()
            report = dict(common, binding=hashlib.sha256(binding).hexdigest(),
                          kv_payload_verified=False, rounds=[item]*3)
            (d / "binding.json").write_bytes(binding)
            (d / "extent.json").write_bytes(json.dumps(report).encode())
            for i in range(1, 4):
                (d / f"paired-{i}.jsonl.gz").write_bytes(data)
            self.assertEqual(verify(d, outputs)["total"]["retained_foreign_responsive"], 3)
            (d / "paired-2.jsonl.gz").write_bytes(data + b"!")
            with self.assertRaises(ValueError):
                verify(d, outputs)
