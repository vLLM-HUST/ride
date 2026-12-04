"""Accounting and safety regression tests; fixtures do not certify runtime performance."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import audit
import measure as m
import mixed
import routing


class Verification(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.d=Path(temp.name)
        binding={k:"a"*64 for k in ("candidate_sha256","model_revision_sha256","configuration_sha256","tokenizer_sha256")}
        binding.update(gpu_uuids=["GPU-"+str(i) for i in range(4)],model="qwen",noop_type="noop",
                       request_type="request-throttling-managed",workspace="unit")
        m.write(self.d/"binding.json",binding)

    def sample(self,i,fail=False):
        p=m.calibration_plan(i);f=self.d/p["key"];f.mkdir()
        m.write(f/"run.json",dict(p,binding=m.digest(self.d/"binding.json")))
        rows=[]
        for r in m.rows_for(p["rate"],p["arrival_seconds"],p["seed"],p["key"]):
            t=r["offset"]
            rows.append(dict(r,outcome="error" if fail else "ok",dispatch=t+.001,first=t+.01,last=t+.1,end=t+.11,
                             prompt_tokens=512,output_tokens=128,output_sha256="0"*64))
        (f/"requests.jsonl").write_text("".join(json.dumps(r)+"\n" for r in rows))
        for name in ("before","after"):m.write(f/(name+".json"),dict(target=1,replicas=[{"replica_id":"r","state":"RUNNING"}],epoch=1))
        return f

    def test_recomputes_budget_and_rejects_duplicate(self):
        path=self.sample(0)
        self.assertAlmostEqual(m.summary(path)["tpot_p95"],.09/127)
        f=path/"requests.jsonl";f.write_text(f.read_text()+f.read_text().splitlines()[0]+"\n")
        with self.assertRaisesRegex(ValueError,"duplicate"):m.summary(path)

    def test_freeze_requires_headroom_and_measured_overload(self):
        self.sample(0,fail=True)
        with self.assertRaisesRegex(ValueError,"bracket"):m.freeze(self.d)

    def test_equal_workload_for_all_arms(self):
        self.sample(0);self.sample(1,fail=True)
        f=m.freeze(self.d)
        self.assertEqual(f["base_rate"],.5)
        self.assertEqual(len(f["jobs"]),3*3*9*4)
        self.assertEqual(f["jobs"][0]["arm"],"ray-default")
        self.assertEqual(f["jobs"][108]["arm"],"ride-off")

    def test_binding_digest_stops_stale_input(self):
        self.sample(0);self.sample(1,fail=True)
        with (self.d/"binding.json").open("a") as f:f.write(" ")
        with self.assertRaisesRegex(ValueError,"calibration registry"):m.freeze(self.d)

    def test_access_join_fails_for_missing_or_cross_node(self):
        line="INFO owned_LLMServer:a r1 req-1 -- POST /r/v1/chat/completions 200 10ms"
        ready={"r1":{"node_id":"one"}}
        self.assertEqual(audit.access_counts([dict(node="one",logs=[line])],"owned","LLMServer:a",{"req-1"},ready),{"r1":1})
        with self.assertRaisesRegex(ValueError,"unmatched"):
            audit.access_counts([dict(node="one",logs=[line])],"other","LLMServer:a",{"req-1"},ready)
        with self.assertRaisesRegex(ValueError,"unexpected"):
            audit.access_counts([dict(node="two",logs=[line])],"owned","LLMServer:a",{"req-1"},ready)

    def test_routing_only_affects_child(self):
        base={"RAY_ADDRESS":"auto"}
        new=routing.cluster_environment(base,"single-ingress")
        self.assertNotIn(routing.VARIABLE,base)
        self.assertEqual(new[routing.VARIABLE],"0")
        with self.assertRaises(ValueError):routing.cluster_environment(base,"unknown")

    def test_mixed_trace_exceeds_one_hour_and_is_exclusive(self):
        self.sample(0);self.sample(1,fail=True)
        m.write(self.d/"frozen.json",m.freeze(self.d));m.write(self.d/"operator.json",dict(test=True))
        cal=[dict(sustainable=True,rate=.5),dict(sustainable=False,rate=1)]
        with patch.object(mixed,"mixed_cal_point",side_effect=cal):
            seal=mixed.generate(self.d)
        self.assertEqual(seal,m.digest(self.d/"mixed-plan.json"))
        trace=m.records(self.d/"mixed.jsonl")
        self.assertGreater(trace[-1]["offset"],3600)
        self.assertEqual({r["rounds"] for r in trace},{1,3})
        with patch.object(mixed,"mixed_cal_point",side_effect=cal):
            with self.assertRaises(FileExistsError):mixed.generate(self.d)


if __name__=="__main__":unittest.main()
