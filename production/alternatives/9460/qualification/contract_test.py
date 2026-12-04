import hashlib
import json
from pathlib import Path
import unittest
from npu_observer import cost, scoped_pod

DIR = Path(__file__).resolve().parent
ROOT = DIR.parents[3]


class QualificationTests(unittest.TestCase):
    def test_frozen_originals(self):
        amendment = json.loads((DIR/"amendment.json").read_text())
        for name, expected in amendment["unchanged"].items():
            self.assertEqual(hashlib.sha256((ROOT/name).read_bytes()).hexdigest(), expected, name)
        required = json.loads((ROOT/"production/ACCEPTANCE.yaml").read_text())["required"]
        self.assertEqual(set(amendment["gates"]), set(required))

    def test_cost_uses_full_recorded_window(self):
        rows = [dict(unix=i, monotonic=i, nodes=dict.fromkeys("abcd",1), available=2,total=4,gcs="gcs")
                for i in (0.,2.,4.,6.)]
        self.assertEqual(cost(rows, 2, 1, 5)["allocated_npu_seconds"], 12)
        self.assertEqual(cost(rows, 2, 1, 5)["traffic_window_npu_seconds"], 8)
        for mutation in (dict(total=0),dict(available=0),dict(unix=30),dict(nodes={}),dict(gcs="different")):
            with self.assertRaises(ValueError):
                cost([rows[0],dict(rows[1],**mutation),*rows[2:]],2,1,5)
        with self.assertRaises(ValueError):
            cost(rows,2,0,7)

    def test_pod_bound_by_uid_and_ip(self):
        pod=dict(metadata=dict(uid="uid",name="w",namespace="ns"),status=dict(podIP="a"),spec=dict(nodeName="host"))
        self.assertEqual(scoped_pod(dict(items=[pod]), "uid","a")["host"],"host")
        with self.assertRaises(ValueError):
            scoped_pod(dict(items=[pod]),"stale","a")


if __name__ == "__main__":
    unittest.main()
