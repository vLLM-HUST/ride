import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from baremetal import HERE, inventory
from image_node import install
from inspect_replicas import audit


class ImageContracts(unittest.TestCase):
    def test_four_hosts_and_model_only_switch(self):
        a=json.loads((HERE/"four-a6000.json").read_text())
        b=json.loads((HERE/"four-a6000-1.5b.json").read_text())
        self.assertEqual(len(inventory(a)),4)
        self.assertEqual(len(inventory(b)),4)
        self.assertNotEqual(a.pop("model"),b.pop("model"))
        self.assertEqual(a,b)

    def test_third_party_gpu_process_is_not_attributed(self):
        cfg={"nodes":[{"ip":"10.0.0.1","ssh":"example"}],"model":{"replicas":1},"root":"/srv/ride/demo"}
        result={"requests":[{"request_id":"r1"}],"capacity":{"replicas":[{"node_ip":"10.0.0.1","replica_id":"rep","actor_id":"actor","pid":5}]}}
        local={"hostname":"test","gpu":["GPU-x,RTX,1"],"processes":[{"gpu_uuid":"GPU-x","in_project_image":False}],
               "matches":[{"file":"replica_rep.log","line":"r1"}]}
        with patch("inspect_replicas.subprocess.check_output",return_value=json.dumps(local)):
            self.assertFalse(audit(cfg,result,Path("/unused"))["accepted"])
        local["processes"][0]["in_project_image"]=True
        with patch("inspect_replicas.subprocess.check_output",return_value=json.dumps(local)):
            self.assertTrue(audit(cfg,result,Path("/unused"))["accepted"])

    def test_foreign_overlay_cannot_be_replaced(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);(root/"site").mkdir();(root/"overlay").mkdir()
            (root/"overlay/manifest.json").write_text("{}")
            (root/"site/.installed").write_text("some-other-digest")
            with self.assertRaisesRegex(ValueError,"Overlay conflict"):install(root)
