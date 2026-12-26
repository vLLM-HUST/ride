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


def sample(name="serve-deployment"):
    path = Path(__file__).resolve().parents[1] / "examples" / (name + ".json")
    return json.loads(path.read_text())["model_services"][0]


class ServeModelTest(unittest.TestCase):
    def test_mod_only_and_mixed(self):
        spec = sample("serve-lumina")
        config = spec["serve"]
        self.assertNotIn("vllm_commit", config)
        self.assertEqual(sm.validate(json.loads(shlex.split(sm.Adapter.command(spec))[-1])), ["lumina"])
        model = config["models"][0]
        model.pop("autoscaling_config", None)
        model["num_replicas"] = 2
        self.assertEqual(sm.validate(spec), ["lumina"])
        config["models"].append(sample()["serve"]["models"][0])
        with self.assertRaisesRegex(ValueError, "HUST commit"):
            sm.validate(spec)
        config["vllm_commit"] = sample()["serve"]["vllm_commit"]
        self.assertEqual(sm.validate(spec), ["lumina", "small"])

    def test_invalid_mod_options(self):
        for change in ({"args": ["--enforce-eager"]}, {"max_ongoing_requests": 2},
                       {"ray_actor_options": {"resources": {"NPU": 2}}},
                       {"ray_actor_options": {"num_gpus": 1}}, {"mod": None},
                       {"autoscaling_config": {"min_replicas": 1, "max_replicas": 2,
                                               "target_ongoing_requests": 2}}):
            spec = sample("serve-lumina")
            model = spec["serve"]["models"][0]
            if "autoscaling_config" in change:
                model.pop("num_replicas", None)
            model.update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                sm.validate(spec)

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

    def _graph(self, spec):
        try:
            import ray
        except ImportError:
            self.skipTest("Requires the optional Serve environment")
        if ray.__version__ != "2.60.0":
            self.skipTest("Requires Ray 2.60.0")
        from ray import serve
        from ray.serve._private.build_app import build_app
        app = sm.build_application(serve, spec, "work")
        graph = build_app(app, name="work")
        self.assertFalse(ray.is_initialized())
        return graph

    def test_mod_graph(self):
        spec = sample("serve-lumina")
        mod = spec["serve"]["models"][0]
        mod.pop("num_replicas", None)
        mod.pop("max_ongoing_requests", None)
        mod["autoscaling_config"] = {"min_replicas": 1, "max_replicas": 2, "target_ongoing_requests": 1}
        self.assertEqual(sm.validate(spec), ["lumina"])
        self.assertEqual({d.name for d in self._graph(spec).deployments}, {"engine-lumina", "ingress"})
        from ride.serve_mod import ModReplica
        mixed = sample()
        mixed["serve"]["models"].append(mod)
        graph = self._graph(mixed)
        engines = {d.name: d for d in graph.deployments}
        self.assertIs(engines["engine-lumina"].func_or_class, ModReplica)
        self.assertIs(engines["engine-small"].func_or_class, sm.Engine)
        config = engines["engine-lumina"]._deployment_config
        self.assertEqual(config.max_ongoing_requests, 1)
        self.assertEqual(config.autoscaling_config.target_ongoing_requests, 1)
        self.assertEqual(engines["ingress"].init_args[2], ["lumina"])

    def test_native_graph(self):
        spec = sample()
        spec["serve"]["models"][1]["router"] = "round-robin"
        graph = self._graph(spec)
        self.assertEqual({d.name for d in graph.deployments}, {"ingress", "engine-small", "engine-large"})
        configs = {d.name: d._deployment_config for d in graph.deployments}
        self.assertTrue(configs["engine-small"].request_router_config.request_router_class.endswith(
            "PowerOfTwoChoicesRequestRouter"))
        self.assertTrue(configs["engine-large"].request_router_config.request_router_class.endswith(
            "RoundRobinRouter"))
        self.assertEqual(configs["engine-large"].autoscaling_config.max_replicas, 2)


class RouterTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        try:
            import starlette
        except ImportError:
            self.skipTest("Requires optional Starlette")

    async def test_task_models_are_isolated(self):
        mod, vllm = MagicMock(), MagicMock()
        ingress = sm.Ingress({}, {"lumina": mod, "small": vllm}, ["lumina"])
        req = SimpleNamespace(method="POST", url=SimpleNamespace(path="/v1/tasks"), body=AsyncMock())
        base = {"model": "lumina", "task": "text", "prompt": "山"}
        for change in ({"model": "small"}, {"model": []}, {"task": "video"}, {"prompt": " "},
                       {"prompt": "a" * 4097}, {"prompt": "a\0"}, {"prompt": 123}, {"path": "/tmp"}):
            req.body.return_value = json.dumps({**base, **change}).encode()
            self.assertEqual((await ingress(req)).status_code, 400)
        for path in ("/v1/chat/completions", "/v1/completions"):
            req.url.path = path
            req.body.return_value = json.dumps(base).encode()
            self.assertEqual((await ingress(req)).status_code, 400)
        mod.options.assert_not_called()
        vllm.options.assert_not_called()
        req.url.path = "/v1/tasks"
        for task in ("text", "t2i"):
            body = json.dumps({**base, "task": task}).encode()
            req.body.return_value = body
            stream = mod.options.return_value.remote.return_value
            stream.__anext__.return_value = (200, "application/json")
            stream.__aiter__.return_value = [b'{"ok":true}']
            response = await ingress(req)
            self.assertEqual([c async for c in response.body_iterator], [b'{"ok":true}'])
            mod.options.return_value.remote.assert_called_with("/v1/tasks", body)
        vllm.options.assert_not_called()

    async def test_stream_and_cancel(self):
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
