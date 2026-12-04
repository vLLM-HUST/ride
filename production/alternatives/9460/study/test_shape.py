import json
from pathlib import Path
import unittest
from shape import arm_configuration,predecessor,stable_model_configuration
from devices import parse_table

HERE=Path(__file__).resolve().parent
BASE=json.loads((HERE/"evidence/bind.json").read_text())["result"]["model"]


class ShapeTests(unittest.TestCase):
    def test_independent_owners_share_the_same_engine_and_ingress(self):
        native=arm_configuration(BASE,"native","r0")
        ride=arm_configuration(BASE,"capacity","r0")
        self.assertEqual(native["args"],ride["args"])
        self.assertEqual(native["id"],ride["id"])
        self.assertEqual(native["endpoint"],arm_configuration(BASE,"native","r2")["endpoint"])
        self.assertEqual(native["endpoint"],ride["endpoint"])
        self.assertTrue(native["external_scaler_enabled"] and ride["external_scaler_enabled"])
        m=native["args"]["llm_configs"][0]
        self.assertDictEqual({k:v for k,v in m.items() if k!="runtime_env"},BASE["args"]["llm_configs"][0])
        self.assertEqual(m["deployment_config"]["ray_actor_options"]["resources"],{"NPU":1})

    def test_stable_registration_only_rebinds_the_actor_witness_directory(self):
        import copy
        earlier=arm_configuration(BASE,"capacity","old")
        current=copy.deepcopy(earlier)
        for config,name in ((earlier,"request-preflight"),(current,"window-1")):
            args=config["args"]
            for env in (args["llm_configs"][0]["runtime_env"],
                        args["ingress_deployment_config"]["ray_actor_options"]["runtime_env"]):
                env["env_vars"]["RIDE_KV_GEOMETRY_DIR"]="/study/model/"+name
        witness=Path("/study/model/request-preflight")
        self.assertEqual(stable_model_configuration(current,earlier,witness),earlier)
        current["endpoint"]="http://another-model"
        with self.assertRaisesRegex(ValueError,"frozen model"):
            stable_model_configuration(current,earlier,witness)

    def test_stable_route_requires_reclaimed_exact_last_ride_job(self):
        import tempfile
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            old=root/"generations/prod-0000000000000001";old.mkdir(parents=True)
            row={"id":"model","job_id":"prior","job_status":"STOPPED"}
            status={"model_services":[row]}
            (old/"job-owner.json").write_text('{"job":"prior","runtime":"my-runtime"}')
            with self.assertRaisesRegex(ValueError,"reclaimed"):
                predecessor(status,"model",root,"my-runtime")
            (old/"physical-after.json").write_text('[{"processes":[]}]')
            self.assertEqual(predecessor(status,"model",root,"my-runtime"),"prior")
            row["job_status"]="RUNNING"
            with self.assertRaisesRegex(ValueError,"active manager"):
                predecessor(status,"model",root,"my-runtime")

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
