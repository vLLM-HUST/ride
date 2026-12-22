import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from examples.r12_gdn import verify, STOCK, PROFILES, WIDTHS, WORKER, check_row


def row(w):
    return dict(ms=[[1.] * 40, [.75] * 40], wins=40, paired_saved_ms=.25,
                median_ms=[1., .75], t=w, graphs=12, replays=8, identical=True)


class ScreenTest(unittest.TestCase):
    def test_damaged_timings(self):
        for edit in (dict(wins=31), dict(identical=False), dict(replays=7),
                     dict(ms=[[1.] * 40, [float("nan")] * 40]), dict(t=24)):
            with self.assertRaises(ValueError):
                check_row(dict(row(48), **edit), 48)

    def test_ranks_and_mapping(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            m = p / "measurement"
            m.mkdir()

            def dump(path, data):
                b = json.dumps(data).encode()
                path.write_bytes(b)
                return hashlib.sha256(b).hexdigest()

            plan = dump(p / "prepared.json", dict(physical=[0, 1], logical=[0, 1], widths=WIDTHS,
                        worker=["tile_worker.py", WORKER], sources=dict(stock=STOCK, value_tiles=PROFILES["value-span"]),
                        qualified=False, release_authorized=False))
            seal = {"tile.jsonl": dump(m / "tile.jsonl", {})}
            data = [row(t) for t in WIDTHS]
            both = dict(runtime=dict(plan=plan, worker=WORKER), mapping=dict(physical_cards=[0, 1],
                        logical_cards=[0, 1]), after=dict(leases_held_for_sample=True))
            both.update({"tile.closed": dict(accepted=True, trace_sha256=seal["tile.jsonl"],
                         kernel_echild=True, sampling_error=None, within_budget=True),
                         "resource-admission": dict(physical_cards=[0, 1], admitted=True),
                         "kernel-0": data, "kernel-1": copy.deepcopy(data)})

            def run(physical):
                for k, value in both.items():
                    seal[k + ".json"] = dump(m / (k + ".json"), value)
                tag = dump(m / "seal.json", seal)
                dump(p / "screen.json", dict(prepared=plan, seal=tag, candidate_widths=WIDTHS,
                     formal=False, release_authorized=False))
                return verify(p, plan_sha=plan, seal_sha=tag, physical=physical, profile="value-span")

            self.assertEqual(run([0, 1]), "value-span")
            with self.assertRaises(ValueError):
                run([0, 3])
            both["kernel-1"][0]["identical"] = False
            with self.assertRaises(ValueError):
                run([0, 1])

    def test_rejected_build(self):
        with self.assertRaises(ValueError):
            verify(".", plan_sha="", seal_sha="", physical=[0, 1], profile="value128")
