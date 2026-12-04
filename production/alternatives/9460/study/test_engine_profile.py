"""Verify that selecting an execution mode leaves the agreed model and serving settings intact."""
import importlib.util
import json
from pathlib import Path


def test_decode_graph_vs_existing_eager_model(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parent
    spec = importlib.util.spec_from_file_location("qwen_configuration", root.parent / "serving" / "serve_qwen.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    candidate = tmp_path / "p6-candidate.json"
    monkeypatch.setattr(module, "CANDIDATE", candidate)
    descriptor = {"disable_log_stats": False}
    candidate.write_text(json.dumps(descriptor))
    eager = module.model_config("NPU", {})
    profile = json.loads((root / "ascend-decode-graph.json").read_text())
    candidate.write_text(json.dumps(dict(descriptor, engine_profile=profile)))
    graph = module.model_config("NPU", {})
    graph_engine = graph["llm_configs"][0]["engine_kwargs"]
    assert graph_engine.pop("compilation_config") == {"cudagraph_mode": "FULL_DECODE_ONLY"}
    assert graph_engine["enforce_eager"] is False
    graph_engine["enforce_eager"] = True
    assert graph == eager
