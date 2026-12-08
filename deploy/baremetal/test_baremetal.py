import copy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from baremetal import HERE, digest, inventory, render
from ride.deployment import validate_plan


class DeploymentTest(unittest.TestCase):
    def setUp(self):
        self.c=json.loads((HERE/"cluster.example.json").read_text())
        self.c["model"]["revision"]="a"*40

    def test_native_endpoint_passes_real_deployment_validator(self):
        with TemporaryDirectory() as d:
            path=Path(d)
            (path/"requirements.lock").write_bytes(b"example")
            self.c["lock_sha256"]=digest(b"example")
            inventory(self.c)
            plan=render(self.c,path,path)
            self.assertEqual(validate_plan(plan)["model_services"][0]["type"],"ray-serve-llm")
            for suffix in ("/other","?token=x","#frag"):
                invalid=copy.deepcopy(plan)
                invalid["model_services"][0]["endpoint"]+=suffix
                with self.assertRaises(ValueError): validate_plan(invalid)

    def test_capacity_and_duplicate_addresses(self):
        self.c["model"]["tp"]=2
        with self.assertRaises(ValueError): inventory(self.c)
        self.c["model"]["tp"]=1
        self.c["nodes"][1]["ip"]=self.c["nodes"][0]["ip"]
        with self.assertRaises(ValueError): inventory(self.c)

    def test_lock_cannot_change_silently(self):
        with TemporaryDirectory() as d:
            path=Path(d)
            (path/"requirements.lock").write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError,"lock digest"): render(self.c,path,path)
