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
