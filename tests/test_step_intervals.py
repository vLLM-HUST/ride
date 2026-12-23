import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from examples.step_intervals import paired


class Intervals(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.arm = dict(interval=[], rows=[dict(issued=1), dict(issued=5)])
        self.trace = dict(control=self.arm, candidate=self.arm)
        for rank in (0, 1):
            rows = [{"rank": rank, "event": "startup"}]
            rows += [dict(event="graph_replay", time=i, tokens=48, target=(i % 2 == 0))
                     for i in range(2, 7)]
            path = self.root / f"microflow-{rank}.jsonl"
            path.write_bytes(b"".join(json.dumps(row).encode() + b"\n" for row in rows))
            self.arm["interval"].append(dict(log=hashlib.sha256(path.read_bytes()).hexdigest(),
                                             steady=dict(n=1, mean_ms=2000)))

    def test_stop(self):
        rows = paired(self.trace, self.root, self.root)["candidate"]
        self.assertEqual([r["target_to_draft_ms"] for r in rows], [1000, 1000])
        self.assertEqual([r["n"] for r in rows], [1, 1])

    def test_pin(self):
        self.arm["interval"][0]["log"] = "0" * 64
        with self.assertRaises(ValueError):
            paired(self.trace, self.root, self.root)

    def test_wrong_population(self):
        self.arm["interval"][1]["steady"]["n"] = 2
        with self.assertRaises(ValueError):
            paired(self.trace, self.root, self.root)
