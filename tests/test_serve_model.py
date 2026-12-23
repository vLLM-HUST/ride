import asyncio
import json
import os
from pathlib import Path
import shlex
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from ride import serve_model as sm


def sample():
    return json.loads((Path(__file__).resolve().parents[1] / "examples/serve-deployment.json").read_text())["model_services"][0]


class ServeModelTest(unittest.TestCase):
    def test_round_trip(self):
        tokens = shlex.split(sm.Adapter.command(sample()))
        self.assertEqual(tokens[:-1], ["exec", "python3", "-m", "ride.serve_model"])
        self.assertEqual(sm.validate(json.loads(tokens[-1])), ["small", "large"])

    def test_invalid_plans(self):
        for change in ({"id": "small"}, {"num_replicas": 1}, {"args": ["--host", "external"]},
                       {"ray_actor_options": {"num_gpus": 0.5}}, {"router": "unknown"},
                       {"model": "download-it"}, {"max_ongoing_requests": 4},
                       {"autoscaling_config": {"min_replicas": 3, "max_replicas": 2,
                                               "target_ongoing_requests": 1}}):
            spec = sample()
            spec["serve"]["models"][1].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                sm.validate(spec)

    def test_exact_application_and_live_catalog(self):
        spec = sample()
        deployments = {name: {"status": "HEALTHY", "replicas": [{"state": "RUNNING"}]}
                       for name in ("ingress", "engine-small", "engine-large")}
        apps = {"work": {"route_prefix": "/", "status": "RUNNING", "deployments": deployments}}
        with patch.object(sm, "_applications", return_value=apps), patch.object(sm, "urlopen") as get:
            probe = lambda job: sm.Adapter.probe_runtime(spec, "http://head", job)["model_ready"]
            self.assertFalse(probe("other"))
            get.assert_not_called()
            self.assertFalse(sm.Adapter.deleted("http://head", "work"))
            self.assertTrue(sm.Adapter.deleted("http://head", "other"))
            for job in ("other", "work"):
                get.return_value.__enter__.return_value.read.return_value = json.dumps({
                    "data": [{"id": "small"}, {"id": "large"}], "ride": sm._identity(spec, job)})
                self.assertEqual(probe("work"), job == "work")
            deployments["engine-large"]["replicas"].clear()
            self.assertFalse(probe("work"))

    def test_engine_owns_only_assigned_devices(self):
        model = sample()["serve"]["models"][0]
        with patch.dict(os.environ, {"ASCEND_RT_VISIBLE_DEVICES": "2,3"}):
            with self.assertRaises(RuntimeError):
                sm._engine_command(model, "path", {"NPU": ["2", "3"]})
            model["ray_actor_options"]["resources"]["NPU"] = 2
            command = sm._engine_command(model, "path", {"NPU": ["2", "3"]})
            self.assertEqual(command[command.index("--tensor-parallel-size") + 1], "2")
            self.assertEqual(command[command.index("--uds") + 1], "path")

    def test_device_identity_requires_ray_assignment(self):
        model = sample()["serve"]["models"][0]
        model["ray_actor_options"] = {"num_gpus": 1}
        with patch.dict(os.environ, {"CUDA_VISIBLE_DEVICES": "3"}):
            with self.assertRaises(RuntimeError):
                sm._engine_command(model, "path", {"GPU": ["1"]})
            command = sm._engine_command(model, "path", {"GPU": ["3"]})
            self.assertEqual(command[command.index("--tensor-parallel-size") + 1], "1")

    def test_engine_provenance(self):
        dist = MagicMock()
        commit = sample()["serve"]["vllm_commit"]
        dist.locate_file.return_value = "/tmp/site/vllm/__init__.py"
        dist.read_text.return_value = json.dumps({"vcs_info": {"commit_id": commit}})
        with patch.object(sm.util, "find_spec", return_value=SimpleNamespace(
                origin="/tmp/site/vllm/__init__.py")), patch.object(sm.metadata, "distribution") as lookup:
            lookup.return_value = dist
            with self.assertRaisesRegex(RuntimeError, "Conflicting"):
                sm._verify_engine(commit)
            lookup.side_effect = [dist, sm.metadata.PackageNotFoundError] * 2
            sm._verify_engine(commit)
            with self.assertRaises(RuntimeError):
                sm._verify_engine("1" * 40)

    def test_parent_death_guard(self):
        with patch.object(os, "execv") as execute, patch("ctypes.CDLL") as library:
            library.return_value.prctl.return_value = 0
            with self.assertRaises(RuntimeError):
                sm._exec_engine(-5, ["engine"])
            execute.assert_not_called()

    def test_driver_cleanup(self):
        ray = MagicMock(__version__="2.60.0")
        ray.serve.status.side_effect = [SimpleNamespace(applications={}, proxies={}),
                                        SimpleNamespace(applications={"work": {}, "foreign": {}})]
        ray.serve.run_many.side_effect = RuntimeError("partial")
        with patch.dict(sys.modules, ray=ray), patch.dict(os.environ, RIDE_SERVE_SUBMISSION_ID="work"), \
                patch.object(sys, "argv", ["ride.serve_model", json.dumps(sample())]), \
                patch.object(sm, "build_application"), patch.object(sm.signal, "signal"):
            with self.assertRaisesRegex(RuntimeError, "partial"):
                sm.main()
            ray.serve.start.assert_called_once()
            ray.serve.delete.assert_called_once_with("work")
            ray.serve.shutdown.assert_not_called()
            ray.serve.status.side_effect = [SimpleNamespace(applications={"foreign": {}}, proxies={})]
            with self.assertRaisesRegex(RuntimeError, "occupied"):
                sm.main()
            ray.serve.delete.assert_called_once_with("work")

    def test_native_graph(self):
        try:
            import ray
        except ImportError:
            self.skipTest("Requires the optional Serve environment")
        if ray.__version__ != "2.60.0":
            self.skipTest("Requires Ray 2.60.0")
        from ray import serve
        from ray.serve._private.build_app import build_app
        spec = sample()
        spec["serve"]["models"][1]["router"] = "round-robin"
        app = sm.build_application(serve, spec, "work")
        graph = build_app(app, name="work")
        self.assertEqual({d.name for d in graph.deployments}, {"ingress", "engine-small", "engine-large"})
        configs = {d.name: d._deployment_config for d in graph.deployments}
        self.assertTrue(configs["engine-small"].request_router_config.request_router_class.endswith(
            "PowerOfTwoChoicesRequestRouter"))
        self.assertTrue(configs["engine-large"].request_router_config.request_router_class.endswith(
            "RoundRobinRouter"))
        self.assertEqual(configs["engine-large"].autoscaling_config.max_replicas, 2)
        self.assertFalse(ray.is_initialized())


class RouterTest(unittest.IsolatedAsyncioTestCase):
    async def test_stream_and_cancel(self):
        try:
            import starlette
        except ImportError:
            self.skipTest("Requires optional Starlette")
        small = MagicMock()
        large = MagicMock()
        ingress = sm.Ingress({}, {"small": small, "large": large})
        req = SimpleNamespace(method="POST", url=SimpleNamespace(path="/v1/chat/completions"),
                              body=AsyncMock(return_value=b'{"model":"large", "stream":true}'))
        stream = large.options.return_value.remote.return_value
        stream.__anext__.return_value = (200, "text/event-stream")
        stream.__aiter__.return_value = [b"one", b"two"]
        response = await ingress(req)
        self.assertEqual(response.headers["content-type"], "text/event-stream")
        self.assertEqual(await anext(response.body_iterator), b"one")
        await response.body_iterator.aclose()
        stream.cancel.assert_called_once()
        large.options.assert_called_once_with(stream=True)
        small.options.assert_not_called()
        req.body.return_value = b'{"model":"missing"}'
        self.assertEqual((await ingress(req)).status_code, 400)
        large.options.assert_called_once()


if __name__ == "__main__":
    unittest.main()
