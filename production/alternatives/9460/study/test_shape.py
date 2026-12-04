import json
from pathlib import Path
import unittest
from shape import arm_configuration
from devices import parse_table

HERE=Path(__file__).resolve().parent
BASE=json.loads((HERE/"evidence/bind.json").read_text())["result"]["model"]


class ShapeTests(unittest.TestCase):
    def test_independent_owners_share_the_same_engine_and_ingress(self):
        native=arm_configuration(BASE,"native","r0")
        ride=arm_configuration(BASE,"capacity","r0")
        self.assertEqual(native["args"],ride["args"])
        self.assertNotEqual(native["id"],ride["id"])
        self.assertTrue(native["external_scaler_enabled"] and ride["external_scaler_enabled"])
        m=native["args"]["llm_configs"][0]
        self.assertDictEqual({k:v for k,v in m.items() if k!="runtime_env"},BASE["args"]["llm_configs"][0])
        self.assertEqual(m["deployment_config"]["ray_actor_options"]["resources"],{"NPU":1})

    def test_real_driver_occupied_and_free_cards(self):
        evidence=json.loads((HERE/"evidence/current-devices.json").read_text())
        rows=[parse_table(r["raw"]) for r in evidence["devices"]]
        self.assertEqual(len(rows),4)
        occupied=[p for r in rows for p in r["processes"]]
        self.assertEqual(len(occupied),1)
        self.assertEqual(occupied[0]["name"],"VLLMWorker")
        self.assertGreater(occupied[0]["memory_mb"],0)
        with self.assertRaises(ValueError):
            parse_table(rows[0]["raw"].split("Process id")[0])

    def test_rejects_native_autoscaling_conflict(self):
        changed=json.loads(json.dumps(BASE))
        changed["args"]["llm_configs"][0]["deployment_config"]["autoscaling_config"]={"max_replicas":4}
        with self.assertRaisesRegex(ValueError,"calibration geometry"):
            arm_configuration(changed,"capacity","r0")

    def test_refuses_foreign_operation_path(self):
        with self.assertRaisesRegex(ValueError,"invalid mode or operation"):
            arm_configuration(BASE,"native","../../active")


if __name__=="__main__":unittest.main()
