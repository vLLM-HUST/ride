"""No Ray process, cloud connection or model required."""
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("offline", ROOT / "scripts/offline_serve.py")
offline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(offline)


def test_entry_rejects_missing_profile(tmp_path):
    r = subprocess.run(["bash", "scripts/one-click.sh", "offline-serve", str(tmp_path)],
                       cwd=ROOT, capture_output=True, text=True)
    assert r.returncode and "profile.json" in r.stderr


def test_offline_digest_before_use(tmp_path):
    f = tmp_path / "input"
    f.write_bytes(b"wrong")
    with pytest.raises(ValueError):
        offline.verify(tmp_path, {"input": hashlib.sha256(b"right").hexdigest()})
    with pytest.raises(ValueError):
        offline.verify(tmp_path, {"../other": "0"*64})


def test_distinct_replicas():
    rows = [{"replica": str(i), "rgb_sha256": "a"*64, "status": 200, "ok": True}
            for i in range(8)]
    offline.check_images(rows, 8)
    for change in ({"ok": False}, {"rgb_sha256": ""}, {"status": 503}, {"replica": "0"}):
        with pytest.raises(ValueError):
            offline.check_images(rows[:-1]+[dict(rows[-1], **change)], 8)
    with pytest.raises(ValueError):
        offline.check_images(rows[:-1], 8)


def test_stale_run_is_never_adopted(tmp_path):
    (tmp_path / "profile.json").write_text("{}")
    state = tmp_path / "state.json"
    state.write_text('{"phase":"failed"}')
    for cmd in ("offline-serve", "offline-status", "offline-benchmark"):
        result = subprocess.run(["bash", "scripts/one-click.sh", cmd, str(tmp_path)],
                                cwd=ROOT, capture_output=True)
        assert result.returncode
    assert json.loads(state.read_text())["phase"] == "failed"


def test_offline_rejects_incompatible_target_before_install(tmp_path):
    profile = {"benchmark": ["original"], "replicas": 8, "machine": "wrong-target"}
    with pytest.raises(RuntimeError, match="architecture"):
        offline.install(tmp_path, profile)


def test_non_wheel_archive_fails_before_venv(tmp_path, monkeypatch):
    import platform
    import sys
    import tarfile

    monkeypatch.chdir(tmp_path)
    for file in ["prepare.sh", "application.py"]:
        Path(file).write_text("exit 1")
    with tarfile.open("offline.tar", "w") as archive:
        archive.add("prepare.sh", "control/unexpected.sh")
    files = {file: hashlib.sha256(Path(file).read_bytes()).hexdigest()
             for file in ("offline.tar", "prepare.sh", "application.py")}
    profile = {"benchmark": ["original"], "replicas": 8, "machine": platform.machine(),
               "python": list(sys.version_info[:2]), "files": files}
    with pytest.raises(ValueError, match="wheel archive"):
        offline.install(tmp_path, profile)
    assert not Path("control-env").exists()
    assert not Path("packages").exists()


def test_live_service_identity_and_single_transition(tmp_path, monkeypatch):
    import io
    import sys

    monkeypatch.chdir(tmp_path)
    state = {"phase": "serving", "port": 8000, "application": "expected", "mode": "original"}
    Path("profile.json").write_text(json.dumps({"benchmark": ["original"]}))
    Path("state.json").write_text(json.dumps(state))
    identity = {"job_id": "unrelated"}

    def models(url, timeout):
        assert url == "http://127.0.0.1:8000/v1/models"
        return io.BytesIO(json.dumps({"ride": identity}).encode())

    monkeypatch.setattr(offline.urllib.request, "urlopen", models)
    for action in ("offline-status", "offline-benchmark"):
        monkeypatch.setattr(sys, "argv", ["offline", action, str(tmp_path)])
        with pytest.raises(RuntimeError, match="identity mismatch"):
            offline.main()
        assert not Path("evaluate.request").exists()
    identity["job_id"] = "expected"
    offline.main()
    assert json.loads(Path("evaluate.request").read_text()) == {"application": "expected"}
    with pytest.raises(FileExistsError):
        offline.main()
    assert json.loads(Path("state.json").read_text()) == state


def test_running_driver_cannot_be_replaced(tmp_path):
    import fcntl

    (tmp_path / "profile.json").write_text("{}")
    with (tmp_path / "run.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        result = subprocess.run(["bash", "scripts/one-click.sh", "offline-serve", str(tmp_path)],
                                cwd=ROOT, capture_output=True, text=True)
    assert result.returncode and "BlockingIOError" in result.stderr
    assert not (tmp_path / "state.json").exists()


@pytest.mark.parametrize("action", ["offline-serve", "offline-benchmark"])
def test_installed_child_enters_run_before_resident_lookup(tmp_path, monkeypatch, action):
    """Both cold paths re-exec after install has already written state.json."""
    import sys

    monkeypatch.chdir(tmp_path)
    profile = {"benchmark": ["original"]}
    Path("profile.json").write_text(json.dumps(profile))
    Path("state.json").write_text('{"phase": "installed"}')
    monkeypatch.setattr(sys, "argv", ["offline", action, str(tmp_path)])
    monkeypatch.setattr(sys, "prefix", str(tmp_path / "control-env"))
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setenv("RIDE_OFFLINE_CHILD", str(tmp_path))
    monkeypatch.setattr(offline.signal, "signal", lambda *_: None)
    calls = []
    monkeypatch.setattr(offline, "run", lambda *args: calls.append(args))
    offline.main()
    assert calls == [(tmp_path, profile, action)]
    assert not Path("evaluate.request").exists()


def test_external_benchmark_rejects_install_in_progress(tmp_path, monkeypatch):
    import sys

    monkeypatch.chdir(tmp_path)
    Path("profile.json").write_text('{"benchmark": ["original"]}')
    Path("state.json").write_text('{"phase": "installed"}')
    monkeypatch.setattr(sys, "argv", ["offline", "offline-benchmark", str(tmp_path)])
    monkeypatch.delenv("RIDE_OFFLINE_CHILD", raising=False)
    with pytest.raises(RuntimeError, match="No matching resident service"):
        offline.main()
    assert not Path("evaluate.request").exists()
