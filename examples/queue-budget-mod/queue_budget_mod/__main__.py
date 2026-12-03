"""Expose read-only decisions through a RIDE-managed external process."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
from pathlib import Path
import os
import time
from urllib.parse import urlsplit

from ride.sdk import PeerClient, PROTOCOL_VERSION, RideClient, StateClient, load_configuration

from . import Adapter, propose


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--configuration", required=True)
    parser.add_argument("--configuration-sha256", required=True)
    args = parser.parse_args()
    config = load_configuration(args.configuration, args.configuration_sha256, role=Adapter.role)
    if type(config["queue_threshold"]) is not int or config["queue_threshold"] <= 0:
        raise ValueError("Supply a positive integer queue threshold")
    age = config["max_age_seconds"]
    if type(age) not in (int, float) or not math.isfinite(age) or age <= 0:
        raise ValueError("Supply a positive finite observation lifetime")
    for field in ("id", "model_service", "request_owner", "request_owner_uid", "job_id"):
        if not isinstance(config[field], str) or not config[field]:
            raise ValueError(f"Supply a nonempty {field}")
    model = urlsplit(config["model_endpoint"])
    if model.query or model.fragment:
        raise ValueError("Invalid observed model endpoint")
    PeerClient(model._replace(path="").geturl())
    # A scoped reader credential must be provisioned by the operator if required.
    reader = Path(config["reader_token_file"]).read_text().strip() if config.get("reader_token_file") else os.environ.get("RIDE_SAMPLE_READ_TOKEN")
    requests = PeerClient(config["request_endpoint"], token=reader, timeout=2)
    states = StateClient(requests)
    ride = RideClient(config["ride_endpoint"], timeout=2)
    identity = dict(id=config["id"], role=Adapter.role, configuration_sha256=config["_sha256"],
                    protocol_version=PROTOCOL_VERSION)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            code = 200
            if self.path == "/identity":
                body = identity
            elif self.path == "/health":
                body = {"status": "ok"}
            elif self.path == "/status":
                body = {"model_service": config["model_service"], "mode": "propose",
                        "action": "activate", "writes": False}
            elif self.path == "/intent":
                try:
                    start = time.monotonic()
                    status = requests.get("/status")
                    model = ride.models.describe(config["model_service"])
                    snapshot = states.observe_instance(config["model_service"])
                    if time.monotonic() - start > age:
                        body = {"reason": "observation window expired"}
                    else:
                        body = propose(config, status=status, model=model, snapshot=snapshot, now=time.time())
                except Exception as error:
                    code, body = 503, {"observation_error": type(error).__name__}
            else:
                code, body = 404, {}
            raw = json.dumps(body, allow_nan=False).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    endpoint = urlsplit(config["endpoint"])
    server = ThreadingHTTPServer((config.get("listen_host", endpoint.hostname), endpoint.port), Handler)
    with server:
        server.serve_forever()


if __name__ == "__main__":
    main()
