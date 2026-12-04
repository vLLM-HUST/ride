"""CPU contract checks; the local HTTP fixture supplies no production P3 evidence."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests

from cancel_probe import abort_record, probe_generation


def test_only_pinned_logger_exact_id_is_accepted():
    rid = "ride-p3-1234"
    response = "chatcmpl-" + rid
    line = "[async_llm.py:887] Aborted request(s) " + response + "-abcdef01,other-id."
    result = abort_record(line, rid, response)
    assert result["engine_request_id"] == response + "-abcdef01"
    assert "other-id" not in str(result) and result["raw_sha256"]
    for other in [line.replace("1234", "12345"), line.replace("async_llm.py", "proxy.py"),
                  line.replace("Aborted request(s)", "Aborting request"),
                  line + " incriminating text", "Request " + response + " aborted."]:
        assert abort_record(other, rid, response) is None


@pytest.fixture
def model_server():
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            rid = self.headers["X-Request-Id"]
            assert req["request_id"] == rid
            row = {"model": req["model"], "id": "chatcmpl-" + rid}
            if req["stream"]:
                first = dict(row, choices=[{"delta": {"content": "Earth."}, "finish_reason": None}])
                finish = dict(row, choices=[{"delta": {}, "finish_reason": "stop"}])
                usage = dict(row, choices=[], usage={"completion_tokens": 1})
                if req["model"] == "mismatch":
                    first["id"] = "chatcmpl-other"
                items = [first, finish, usage]
                payload = "".join("data: "+json.dumps(x)+"\n\n" for x in items) + "data: [DONE]\n\n"
            else:
                resp = dict(row, choices=[{"message": {"content": "Earth."}}], usage={"completion_tokens": 1})
                payload = json.dumps(resp)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream" if req["stream"] else "application/json")
            self.end_headers()
            self.wfile.write(payload.encode())
        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    worker = threading.Thread(target=server.serve_forever)
    worker.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        worker.join()
        server.server_close()


def test_local_stream_nonstream_and_partial_read(tmp_path, model_server):
    with requests.Session() as http:
        http.trust_env = False
        rid, response = probe_generation(http, model_server, "model", True, tmp_path, cancel=True)
        assert response == "chatcmpl-" + rid
        probe_generation(http, model_server, "model", True, tmp_path)
        probe_generation(http, model_server, "model", False, tmp_path)
        with pytest.raises(ValueError, match="unbound"):
            probe_generation(http, model_server, "mismatch", True, tmp_path, cancel=True)
    rows = [json.loads(line) for line in (tmp_path/"events.jsonl").read_text().splitlines()]
    assert sum(r["event"] == "client_closed" for r in rows) == 1
    assert sum(r["event"] == "done" for r in rows) == 1
    assert sum(r["event"] == "response" for r in rows) == 1
