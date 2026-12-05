import json
from pathlib import Path
import subprocess
from types import SimpleNamespace

import observe_job


def test_ssh_disconnect_during_running_job_does_not_release_window(monkeypatch):
    evidence = Path(__file__).parent / "evidence"
    outcomes = iter([subprocess.CalledProcessError(255, ["ssh"]), "RUNNING", "RUNNING", "FAILED"])
    readbacks = []
    def read(cmd, raw=None):
        if "pods" in cmd:
            return SimpleNamespace(stdout=json.dumps({"items":[{"metadata":{"name":"head"},"status":{"phase":"Running"}}]}).encode())
        assert cmd[cmd.index("--") + 1:][:2] == ["python", "-c"]
        spec=json.loads(cmd[-1])
        assert spec["options"]["--manifest-sha256"] == json.loads((evidence/"freeze.json").read_bytes())["result"]["seal"]
        state=next(outcomes)
        if isinstance(state, Exception):raise state
        readbacks.append(state)
        return SimpleNamespace(stdout=json.dumps({"status":state}).encode())
    monkeypatch.setattr(observe_job,"invoke",read)
    monkeypatch.setattr(observe_job.time,"sleep",lambda _:None)
    result=observe_job.terminal(evidence)
    assert result["status"]=="FAILED"
    assert readbacks==["RUNNING","RUNNING","FAILED"]
