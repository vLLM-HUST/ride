"""CPU-only regression tests of release scheduling, failure reporting and evidence boundaries."""
import base64
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import campaign
import export
import measure
import mixed


class DriverTests(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name).resolve()

    def test_export_rejects_private_files_and_links(self):
        (self.root/"operator.json").write_text("private")
        (self.root/"frozen.json").symlink_to("operator.json")
        with self.assertRaisesRegex(ValueError,"exportable"):
            export.page(self.root,"operator.json",0,12)
        with self.assertRaisesRegex(ValueError,"symlink"):
            export.page(self.root,"frozen.json",0,12)
        (self.root/"frozen.json").unlink()
        (self.root/"frozen.json").write_bytes(b"frozen")
        page=export.page(self.root,"frozen.json",2,2)
        self.assertEqual(base64.b64decode(page["data"]),b"oz")
        self.assertEqual(page["sha256"],hashlib.sha256(b"frozen").hexdigest())

    def test_interrupted_switch_binds_previous_capsule(self):
        old={"run":"prod-old","capsule":"1"*64}
        row={"current":old,"pending":None}
        target={"current":{"run":"prod-new"},"previous":old["capsule"],"pending":None}
        state={"run":old["run"],"campaign":"owned"}
        with patch.object(campaign,"generation",side_effect=[(row,{"shape":"native"}),
                     (target,{"shape":"capacity","campaign":"owned"})]), patch.object(campaign,"cli") as call:
            campaign.switch(self.root,self.root/"journal.json",state,"capacity",None)
        self.assertEqual(state["run"],"prod-new")
        self.assertEqual(call.call_args.args[1],"switch")

    def test_unknown_prior_switch_rejected(self):
        state={"run":"old","campaign":"owned","switch":{"from":"old","to":"capacity","capsule":"prior"}}
        with patch.object(campaign,"generation",return_value=({"current":{"run":"new"},"previous":"foreign","pending":None},
                                                               {"shape":"capacity","campaign":"owned"})):
            with self.assertRaisesRegex(ValueError,"identity mismatch"):
                campaign.switch(self.root,self.root/"journal.json",state,"capacity",None)

    def test_manifest_requires_exact_schedule(self):
        data=json.dumps({"jobs":[],"base_rate":1,"protocol":measure.digest(measure.PROTOCOL)}).encode()
        sha=hashlib.sha256(data).hexdigest()
        page={"sha256":sha,"path":"frozen.json","offset":0,"next_offset":len(data),
              "size":len(data),"data":base64.b64encode(data).decode()}
        with patch.object(campaign,"dispatch",return_value={"export":page}):
            with self.assertRaisesRegex(ValueError,"matrix schedule"):
                campaign.manifest(self.root,"run",sha)

    def test_failed_mixed_audit_persists_and_returns_nonzero(self):
        result={"failures":[{"program_id":"p","outcome":"failed"}],"unexplained_loss_review_required":True}
        with patch("builtins.print"):
            self.assertEqual(mixed.publish_audit(self.root,result),3)
        self.assertEqual(measure.read(self.root/"dynamic-audit.json"),result)
        with self.assertRaisesRegex(ValueError,"prior mixed audit differs"):
            mixed.publish_audit(self.root,dict(result,failures=[]))

    def test_frozen_mixed_calibration_and_operator_are_rechecked(self):
        cal=[dict(rate=.125,sustainable=True),dict(rate=.25,sustainable=False)]
        measure.write(self.root/"operator.json",{"generation":"fixture"})
        with patch.object(mixed,"mixed_cal_point",side_effect=cal*2):
            sha=mixed.generate(self.root)
            self.assertEqual(mixed.verify_mixed_manifest(self.root,sha)["length"],3660)
        with patch.object(mixed,"mixed_cal_point",side_effect=[dict(cal[0],rate=1),cal[1]]):
            with self.assertRaisesRegex(ValueError,"sealed inputs differ"):
                mixed.verify_mixed_manifest(self.root,sha)
        (self.root/"operator.json").write_text("{}")
        with self.assertRaisesRegex(ValueError,"sealed inputs differ"):
            mixed.verify_mixed_manifest(self.root,sha)
