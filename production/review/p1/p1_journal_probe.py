"""Qualification-only CPU action owner. Its external effect is a durable file append."""
import argparse
import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from ride.sdk import PROTOCOL_VERSION, PythonControllerAdapter, load_configuration
from ride.sdk.external_actions import ExternalActionOwner
from ride.sdk.journal import UnknownOutcome


class Adapter(PythonControllerAdapter):
    module = "p1_journal_probe"
    role = "p1-journal-probe"


def serve(config):
    import ray
    ray.init(address="auto", namespace=os.environ["RAY_NAMESPACE"], log_to_driver=False)
    endpoint = urlsplit(config["endpoint"])
    assert endpoint.hostname == "127.0.0.1"
    directory = Path(config["state_file"]).parent
    assert directory.name.startswith("p1-") and directory.stat().st_uid == os.getuid()
    effects = directory / "effects.jsonl"
    owner = ExternalActionOwner(config, "RuntimeState", "append")
    identity = {"id": config["id"], "role": Adapter.role, "configuration_sha256": config["_sha256"],
                "protocol_version": PROTOCOL_VERSION}

    def observe():
        return {"deployed_at": effects.stat().st_ino}

    def append(parameters, observations):
        with effects.open("a") as stream:
            stream.write(json.dumps({"value":parameters["value"],"pid":os.getpid(),"inode":observations["deployed_at"]})+"\n")
            stream.flush()
            os.fsync(stream.fileno())
        if parameters["value"] == "interrupt-before-receipt":
            os._exit(75)
        return {"appended":parameters["value"]}

    class Handler(BaseHTTPRequestHandler):
        def reply(self, status, data):
            raw = json.dumps(data).encode()
            self.send_response(status)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            routes = {"/identity":identity,"/health":{"status":"ok"},"/status":{"pid":os.getpid(),"namespace":ray.get_runtime_context().namespace,"ray_job_id":ray.get_runtime_context().get_job_id()},
                      "/state":owner.snapshot(observe())}
            self.reply(200, routes[self.path]) if self.path in routes else self.reply(404,{})

        def do_POST(self):
            if self.path != "/actions":
                return self.reply(404,{})
            try:
                action = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                result = owner.apply(action,self.headers.get("Authorization","").removeprefix("Bearer "),observe,append)
            except PermissionError as error:
                return self.reply(403,{"error":str(error)})
            except (UnknownOutcome,ValueError) as error:
                return self.reply(409,{"error":str(error),"exception":type(error).__name__})
            self.reply(200,result)
    with HTTPServer((endpoint.hostname,endpoint.port),Handler) as server:
        server.serve_forever()


if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--configuration",required=True)
    parser.add_argument("--configuration-sha256",required=True)
    args=parser.parse_args()
    serve(load_configuration(args.configuration,args.configuration_sha256,role=Adapter.role))
