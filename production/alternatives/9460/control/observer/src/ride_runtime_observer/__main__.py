"""Read public Runtime capabilities without writing or adopting model and controller resources."""
import argparse
import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from ride.sdk import PROTOCOL_VERSION, RideClient, load_configuration
from . import Adapter


def main():
    cli=argparse.ArgumentParser()
    cli.add_argument("--configuration",required=True)
    cli.add_argument("--configuration-sha256",required=True)
    args=cli.parse_args()
    cfg=load_configuration(args.configuration,args.configuration_sha256,role=Adapter.role)
    target=urlsplit(cfg["endpoint"])
    if target.hostname != "127.0.0.1" or not target.port:
        raise ValueError("observer must have an owned loopback endpoint")
    client=RideClient(cfg["runtime"],timeout=3)
    identity=dict(id=cfg["id"],role=Adapter.role,configuration_sha256=cfg["_sha256"],protocol_version=PROTOCOL_VERSION)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            code=200
            if self.path=="/identity":
                row=identity
            elif self.path in ("/health","/status"):
                try:
                    caps=client.get("/api/v1/capabilities")
                    if caps["protocol_version"]!=PROTOCOL_VERSION or caps["conditional_start"] is not True:
                        raise ValueError("unsupported Runtime")
                    row={"status":"ok","observed_at":time.time(),"runtime":cfg["runtime"],"capabilities":caps}
                except Exception as e:
                    row={"status":"degraded","error":type(e).__name__};code=503
            else:
                code=404;row={"error":"Unknown resource"}
            raw=json.dumps(row).encode()
            self.send_response(code)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(raw)))
            self.end_headers(); self.wfile.write(raw)

        def log_message(self,*args):
            pass

    with ThreadingHTTPServer((target.hostname,target.port),Handler) as server:
        server.serve_forever()


if __name__=="__main__":
    main()
