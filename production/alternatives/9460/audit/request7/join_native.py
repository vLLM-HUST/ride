"""Recompute the 144-request trace from original payloads and LLMServer log lines."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re


def read(path):
    return json.loads(path.read_bytes())


def verify(folder):
    here = Path(__file__).resolve()
    contract = read(here.parents[2] / "study/trace144-contract.json")
    descriptor = read(here.parents[4] / "wheels/9460-request-metrics7.json")
    run = read(folder / "run.json")
    assert contract["candidate_wheel_sha256"] == descriptor["sha256"]
    for name, expected in descriptor["source_sha256"].items():
        receipt = "ride_managed_original.py" if name == "upstream.py" else name
        assert run["source_sha256"][receipt] == expected, name
    assert run["model"] == "qwen-0.5b" and run["request_endpoint"] != run["model_endpoint"]
    assert [run[k] for k in ("sample_size","input_tokens","output_tokens","seed","rate","business_timeout")] == [144,512,128,93101,1.2,-1]
    before = read(folder / "before.json")
    assert before == read(folder / "after.json")
    replica, = before["replicas"]
    assert replica["state"] == "RUNNING" and before["application"] == run["application"]
    assert before["deployment"] == run["deployment"]
    rows = [json.loads(x) for x in (folder / "requests.jsonl").read_bytes().splitlines()]
    assert len(rows) == 144 and {r["index"] for r in rows} == set(range(144))
    client_ids = {r["request"] for r in rows}
    assert len(client_ids) == 144
    for row in rows:
        assert re.fullmatch(r"ride-trace7-[a-z0-9-]+-" + str(row["index"]), row["request"])
        assert row["outcome"] == "ok" and row["http"] == 200 and row["done"] is True
        assert len(row["response_ids"]) == 1 and row["dispatch"] <= row["first"] <= row["end"]
        assert row["usage"]["prompt_tokens"] == 512 and row["usage"]["completion_tokens"] == 128
        assert row["output_sha256"] != hashlib.sha256(b"").hexdigest()
    pattern = re.compile(r" " + re.escape(run["application"]+"_"+run["deployment"]) +
                         r" (\S+) (\S+) -- CALL chat OK ")
    native = Counter()
    for server in read(folder / "replica-access.json")["servers"]:
        for line in server["logs"]:
            match = pattern.search(line)
            if match and match[2] in client_ids:
                assert server["node"] in {replica["node_ip"], replica["node_id"]}
                assert match[1] == replica["replica_id"]
                native[match[2]] += 1
    assert native == Counter({rid:1 for rid in client_ids}), native - Counter(client_ids)
    return {"runtime":run["runtime"], "model_job":run["model_job"], "request_job":run["request_job"],
            "requests":len(rows),"distinct_native_calls":len(native),"replica":replica, "originals":{
                name:hashlib.sha256((folder/name).read_bytes()).hexdigest()
                for name in ("run.json","before.json","after.json","requests.jsonl","replica-access.json")}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    print(json.dumps(verify(parser.parse_args().folder), indent=2))
