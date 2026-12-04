"""Independent offline check, including the plain file and final SQLite database."""
import hashlib
import json
import sqlite3
import sys
from pathlib import Path


def verify(directory, wheel):
    raw = [json.loads(x) for x in (directory/"events.jsonl").read_text().splitlines()]
    events = {r["stage"]:r for r in raw}
    assert len(raw) == len(events)
    env = events["environment"]
    assert env["namespace"] == env["mod_status"]["namespace"] and env["mod_status"]["ray_job_id"]
    assert env["probe_wheel_sha256"] == hashlib.sha256(wheel.read_bytes()).hexdigest()
    assert env["ray"] == "2.60.0" and env["core"] == "0.3.5rc2" and env["resources"]["CPU"] == 1
    assert not env["resources"].keys() & {"GPU","NPU"}
    expected = {"unauthorized-management":403,"unauthorized-action":403,"wrong-job":409,"foreign-owner":409,
                "stale-version":409,"conflicting-operation":409,"uncertain-replay-after-fault":409}
    for name, status in expected.items():
        assert events[name]["http"] == status and events[name]["before"] == events[name]["after"]
    assert "unknown" in events["uncertain-replay-after-fault"]["error"].lower()
    assert events["transport-ended"]["exception"] in {"RemoteDisconnected","ConnectionResetError","URLError"}
    with sqlite3.connect(f"file:{directory/'journal.sqlite'}?mode=ro&immutable=1",uri=True) as database:
        ops = database.execute("SELECT id,status,result FROM operations ORDER BY created").fetchall()
        revision = json.loads(database.execute("SELECT value FROM metadata WHERE key='state'").fetchone()[0])["revision"]
    assert len(ops) == 2 and revision == 1
    assert ops[0][:2] == ("first","COMPLETED") and ops[1] == ("uncertain","UNKNOWN",None)
    rows = [json.loads(s) for s in (directory/"effects.jsonl").read_text().splitlines()]
    assert [r["value"] for r in rows] == ["one","interrupt-before-receipt"]
    assert rows[0]["inode"] == rows[1]["inode"] == events["release"]["files"]["inode"]
    receipt = json.loads(ops[0][2])
    restart = events["completed-replay-after-replacement"]
    assert restart["job0"] != restart["job1"] and restart["status0"] == "FAILED" and restart["status1"] == "RUNNING"
    assert events["release"]["job0"] == "FAILED" and events["release"]["job1"] == "STOPPED"
    assert restart["result"] == receipt == events["same-generation-replay"]["result"]
    assert rows == restart["after"]["file"] == events["release"]["files"]["file"]
    return {"rejected":expected,"committed":1,"unknown":1,"physical_effects":len(rows),
            "completed_replayed_without_effect":True,"unknown_replayed_without_effect":True,
            "ray_namespace":env["namespace"],"initial_job":restart["job0"],"replacement_job":restart["job1"],
            "physical_scope":"dedicated CPU filesystem, no inference or accelerator"}


if __name__=="__main__":
    print(json.dumps(verify(Path(sys.argv[1]).resolve(),Path(sys.argv[2])),indent=2))
