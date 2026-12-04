from pathlib import Path
import pytest
from graph_evidence import collect


def test_worker_and_served_requests(tmp_path):
    (tmp_path/"serve").mkdir()
    worker=tmp_path/"worker-ab-01-13.err"
    worker.write_text("Graph capturing finished in 9 secs, took 0.12 GiB\nReplaying aclgraph\n")
    access=tmp_path/"serve/replica_app_LLMServer_qwen_r.log"
    access.write_text("INFO x app_LLMServer:qwen r one -- CALL chat OK 3ms\nINFO x app_LLMServer:qwen r two -- CALL chat OK 2ms\n")
    def read():return collect(tmp_path,"app","LLMServer:qwen","r","ab",13,["one","two"])
    assert read()["replay"][0]["line"]==2 and set(read()["requests"])=={"one","two"}
    (tmp_path/"worker-aa-02-20.err").write_bytes(worker.read_bytes())
    worker.write_text("Graph capturing finished in 9 secs, took 0.12 GiB\n")
    with pytest.raises(ValueError,match="replay absent"):read()
    worker.write_text("Graph capturing finished in 9 secs, took 0.12 GiB\nReplaying aclgraph\n")
    access.write_text("INFO x other_LLMServer:qwen r one -- CALL chat OK 3ms\nINFO x app_LLMServer:qwen r two -- CALL chat OK 2ms\n")
    with pytest.raises(ValueError,match="not joined"):read()
