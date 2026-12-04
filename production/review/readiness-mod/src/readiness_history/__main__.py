import argparse
import json
import hmac
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from ride.sdk import Journal, PROTOCOL_VERSION, RideClient, load_configuration, validate_action

from . import Adapter


def record(journal, resource, observed_at):
    job = resource.get("job_id")
    if not isinstance(job, str) or not job or type(resource.get("ready")) is not bool:
        raise ValueError("Expected an actual model Job identity and readiness")

    def update(state):
        identity = [resource["id"], job, resource["ready"]]
        if state.get("identity") != identity:
            state["transitions"] = state.get("transitions", 0) + 1
            state["identity"] = identity
            state["last_transition"] = observed_at
        state["observations"] = state.get("observations", 0) + 1
        state["observed_at"] = observed_at

    journal.mutate(update)


def serve(config):
    name = config["model_service"]
    bound = urlsplit(config["endpoint"])
    interval = config.get("interval", 2)
    if not name or type(interval) not in (float, int) or not 0.25 <= interval <= 60:
        raise ValueError("Set model_service and interval between 0.25 and 60 seconds")
    if bound.hostname != "127.0.0.1" or not bound.port:
        raise ValueError("Use a dedicated loopback port on the Mod Job's node")
    token_file = config.get("reader_token_file")
    token = Path(token_file).read_text().strip() if token_file else None
    client = RideClient(config["ride_endpoint"], token=token, timeout=5)
    journal = Journal(config["state_file"], config["id"])
    identity = {"id": config["id"], "role": Adapter.role, "configuration_sha256": config["_sha256"],
                "protocol_version": PROTOCOL_VERSION}
    writer_token = Path(config["writer_token_file"]).read_text().strip()
    if len(writer_token) < 32 or not config.get("writer_id"):
        raise ValueError("Scoped writer identity and credential are required")
    journal.mutate(lambda state: state.setdefault("owner_id", config["id"]))

    def select(state):
        transition = state.get("transitions", 0)
        acknowledged = state.get("acknowledged", 0)
        return config["_sha256"], {"transition": transition, "acknowledged": acknowledged,
                                   "pending": transition > acknowledged}, {}

    def acknowledge(state, params):
        if (set(params) != {"transition"} or type(params["transition"]) is not int
                or params["transition"] != state.get("transitions") or params["transition"] < 1):
            raise ValueError("Observed model transition changed")
        state["acknowledged"] = params["transition"]
        return {"acknowledged": state["acknowledged"]}

    stop = threading.Event()
    lock = threading.Lock()
    latest = {"error": "AwaitingFirstObservation", "checked_at": None}

    def observe():
        while not stop.is_set():
            error = None
            now = time.time()
            try:
                result = client.models.describe(name)
                if result["id"] != name:
                    raise ValueError("Observed a different model service")
                record(journal, result, now)
            except Exception as exc:
                error = type(exc).__name__
            with lock:
                latest.update(error=error, checked_at=now)
            stop.wait(interval)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            with lock:
                sample = latest.copy()
            code = 200
            if self.path == "/health":
                data = {"status": "ok" if sample["error"] is None else "degraded"}
            elif self.path == "/identity":
                data = identity
            elif self.path == "/state":
                data = journal.observe_object("RuntimeState", config["id"], select)
            elif self.path == "/status":
                data = {"model_service": name, **journal.snapshot(), **sample}
            else:
                data, code = {"error": "Unknown route"}, 404
            self.reply(data, code)

        def do_POST(self):
            if self.path != "/actions":
                return self.reply({"error": "Unknown route"}, 404)
            authorization = self.headers.get("Authorization", "")
            if not hmac.compare_digest(authorization, "Bearer "+writer_token):
                return self.reply({"error": "Writer credential required"}, 403)
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 65536:
                    raise ValueError("Invalid body length")
                action = validate_action(json.loads(self.rfile.read(length)))
                if (action["actor_id"] != config["writer_id"] or action["action"] != "acknowledge"
                        or action["target"]["kind"] != "RuntimeState" or action["target"]["name"] != config["id"]):
                    return self.reply({"error": "Action outside grant"}, 403)
                result = journal.apply_action(action, select, acknowledge)
            except (ValueError, KeyError, TypeError):
                return self.reply({"error": "Invalid or stale action"}, 409)
            self.reply(result, 200)

        def reply(self, data, code):
            raw = json.dumps(data, allow_nan=False).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    try:
        with ThreadingHTTPServer((bound.hostname, bound.port), Handler) as server:
            thread = threading.Thread(target=observe, daemon=True)
            thread.start()
            try:
                server.serve_forever()
            finally:
                stop.set()
                thread.join()
    finally:
        journal.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--configuration", required=True)
    parser.add_argument("--configuration-sha256", required=True)
    args = parser.parse_args()
    serve(load_configuration(args.configuration, args.configuration_sha256, role=Adapter.role))
