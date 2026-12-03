"""Negative cases for the wire evidence verifier. These fixtures make no release claims."""
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

import verify_v01 as probe


class VerifierTest(unittest.TestCase):
    def test_stream_requires_identity_content_finish_and_done(self):
        chunk = {"model": "a", "choices": [{"delta": {"content": "red"}, "finish_reason": "stop"}]}
        wire = "data: " + json.dumps(chunk) + "\r\n\r\ndata: [DONE]\r\n\r\n"
        probe.check_stream(wire, "a")
        for text in (wire.replace('"a"', '"b"'), wire.replace("stop", "error"),
                     wire.replace("red", ""), wire.replace("[DONE]", "interrupted")):
            with self.assertRaises(probe.CheckFailure):
                probe.check_stream(text, "a")

    def test_ready_requires_distinct_actors(self):
        dep = {"status": "HEALTHY", "target_num_replicas": 4, "replicas": [
            {"state": "RUNNING", "actor_id": str(i), "replica_id": str(i)} for i in range(4)]}
        probe.check_replicas({"status": "RUNNING"}, dep, 4)
        dep["replicas"][-1]["actor_id"] = "0"
        with self.assertRaisesRegex(probe.CheckFailure, "actor_id"):
            probe.check_replicas({"status": "RUNNING"}, dep, 4)

    def test_disconnected_api_persists_nonpass(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "receipt.json"
            args = ["chat", "--base-url", "http://test.invalid", "--model", "a",
                    "--model", "b", "--output", str(output)]
            with patch.object(probe, "request", side_effect=ConnectionRefusedError("closed")):
                self.assertEqual(probe.main(args), 3)
            receipt = json.loads(output.read_text())
            self.assertEqual((receipt["status"], receipt["g1"]), ("BLOCKED", "NOT_ASSESSED"))
            with self.assertRaises(SystemExit):
                probe.main(args)
            self.assertEqual(json.loads(output.read_text()), receipt)

    def test_distribution_joins_exact_client_ids_to_distinct_ready_replicas(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            args = SimpleNamespace(sample=root / "client", replicas=root / "topology",
                                   log=[root / "access"], model="qwen")
            observed, entries, replicas = [], [], []
            for index in range(4):
                request_id, replica = f"{index:032x}", str(index)
                body = json.dumps({"model": "qwen", "choices": [{"finish_reason": "stop",
                                  "message": {"content": "red"}}],
                                  "usage": {"prompt_tokens": 9, "completion_tokens": 1}})
                observed.append({"request_id": request_id, "http_status": 200,
                                 "payload": {"model": "qwen"}, "body": body})
                replicas.append({"replica_id": replica, "actor_id": replica, "state": "RUNNING"})
                entries.append(f"INFO app_LLMServer:qwen {replica} {request_id} -- CALL chat OK 22.3ms")
            args.sample.write_text(json.dumps({"subcheck": "sample", "observations": observed}))
            target = {"application": "app", "deployment": "LLMServer:qwen", "status": "RUNNING",
                      "deployment_status": "HEALTHY", "target_num_replicas": 4, "replicas": replicas}
            args.replicas.write_text(json.dumps({"subcheck": "replicas", "observations": [
                {"http_status": 200, "target": target}]}))
            args.log[0].write_text("\n".join(entries))
            probe.distribution(args, {"observations": []})
            for wrong in (entries[1:], entries + entries[:1],
                          [e.replace("app_LLMServer:", "another_LLMServer:") for e in entries]):
                args.log[0].write_text("\n".join(wrong))
                with self.assertRaisesRegex(probe.CheckFailure, "joins"):
                    probe.distribution(args, {"observations": []})

    def test_self_report_or_historical_aggregate_is_not_replica_evidence(self):
        with self.assertRaises(KeyError):
            probe.check_replicas({"status": "RUNNING"}, {"status": "HEALTHY", "result": "PASS"}, 4)


if __name__ == "__main__":
    unittest.main()
