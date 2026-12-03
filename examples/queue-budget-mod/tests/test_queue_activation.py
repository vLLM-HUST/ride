import unittest

from ride.sdk import StateClient
from ride.sdk.testing import StatePeerFixture
from queue_budget_mod import propose


class ReplicaFixture(StatePeerFixture):
    def call(self, path, body):
        self.test_case.assertEqual(path, "/control/activate")
        return {"replica": body["replica"], "job_id": body["job_id"], "activated": True}


class TestActivation(unittest.TestCase):
    def setUp(self):
        peer = ReplicaFixture(owner_id="request-pool")
        peer.test_case = self
        self.addCleanup(peer.close)
        self.states = StateClient(peer)
        self.snapshot = self.states.observe_instance("standby")
        self.model = dict(id="standby", job_id="model-one", ready=True, job_status="RUNNING",
                          endpoint="http://model:8458")
        self.config = dict(id="queue-sample", model_service="standby", job_id="model-one",
                           model_endpoint=self.model["endpoint"], request_owner="request-pool",
                           request_owner_uid=self.snapshot["owner_uid"], max_age_seconds=2,
                           queue_threshold=3)

    def evaluate(self, waiting, **kwargs):
        observations = dict(snapshot=self.snapshot, model=self.model,
                            now=self.snapshot["observed_at"] + 0.1)
        return propose(self.config, status={"waiting_requests": waiting}, **(observations | kwargs))

    def test_condition_and_reconciliation_at_fixture(self):
        first = self.evaluate(3)
        self.assertEqual(self.evaluate(4)["intent"], first["intent"])
        # The harness plays the authorized executor. The Mod never calls apply.
        receipt = self.states.apply(first["intent"])
        self.assertTrue(receipt["result"]["activated"])
        self.assertEqual(self.states.result(first["intent"]["operation_id"]), receipt)
        after = self.states.observe_instance("standby")
        self.assertEqual(after["state"], {"phase": "active", "job_id": "model-one"})
        self.assertNotEqual(self.snapshot["resource_version"], after["resource_version"])
        self.assertNotIn("intent", self.evaluate(9, snapshot=after, now=after["observed_at"]))
        self.assertEqual(self.states.apply(first["intent"]), receipt)

    def test_withhold_on_unknown_and_out_of_scope(self):
        for waiting in (None, -1, 2, True):
            self.assertNotIn("intent", self.evaluate(waiting))
        for change in ({"job_id": "replaced"}, {"id": "other"}, {"endpoint": "http://different"},
                       {"job_status": "STOPPED"}, {"ready": False}):
            self.assertNotIn("intent", self.evaluate(4, model=self.model | change))
        for difference in (-1, 4):
            self.assertNotIn("intent", self.evaluate(4, now=self.snapshot["observed_at"] + difference))
        with self.assertRaisesRegex(ValueError, "owner changed"):
            self.evaluate(5, snapshot=self.snapshot | {"owner_uid": "different"})
