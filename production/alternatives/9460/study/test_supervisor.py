"""Unit checks of coordinator ownership and final cleanup; they make no performance claims."""
from contextlib import ExitStack
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import supervisor


class CoordinatorTests(unittest.TestCase):
    def test_completed_negative_audit_releases_its_owned_shape(self):
        with tempfile.TemporaryDirectory() as temp, ExitStack() as patches:
            base=Path(temp)
            gen="private";cal="prod-0123456789abcdef"
            campaign=base/gen;study=campaign/"study";study.mkdir(parents=True);campaign.chmod(0o700)
            scope=campaign/"generations"/cal;scope.mkdir(parents=True)
            (scope/"native-owner.json").write_text('{"runtime":"runtime"}')
            (study/"binding.json").write_text("{}")
            (study/"frozen.json").write_text("{}")
            (study/"production-audit.json").write_text('{"framework_budget_met":false,"scaling":[{"passed":false}]}')
            seal=hashlib.sha256(b"{}").hexdigest()
            facts=dict(run=gen,runtime="runtime",binding=seal,calibration_scope=cal)
            owner=dict(mode="native",operation="case",scope=cal)
            path=campaign/"orchestration";path.mkdir(mode=0o700)
            (path/"handoff.json").write_text(json.dumps(facts))
            (path/"checkpoint.json").write_text(json.dumps(dict(study=facts,owner=owner,completed=324,phase="AUDITING")))
            args=SimpleNamespace(expected_run=gen,expected_binding=seal,expected_runtime="runtime",calibration_scope=cal,attempt="test",action="run")
            calls=[]
            def invoke(script,phase,*args,**kw):
                calls.append((script,phase,kw))
                if phase=="next":return '{"completed":324,"total":324,"next":null}'
                return "{}"
            for target,value in (("STUDY",base),("parse",lambda:args),("active_generation",lambda _:({"run":gen},None)),("invoke",invoke)):
                patches.enter_context(patch.object(supervisor,target,value))
            with patch("builtins.print"):supervisor.main()
            result=json.loads((path/"checkpoint.json").read_text())
            self.assertEqual(result["phase"],"FINISHED_WITH_NEGATIVE_RESULTS")
            self.assertIsNone(result["owner"])
            self.assertEqual(calls[-1][:2],("shape","stop"))
            self.assertEqual(calls[-2][2]["accepted"],(0,3))


if __name__=="__main__":unittest.main()
