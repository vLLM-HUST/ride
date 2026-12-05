"""Dispatch the frozen 9460 P4/P5 study within its existing private Ray cluster."""
import argparse
import json
from operate import HERE, DEPLOY, K, call, install


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("check","trace7-start","trace7-fault","trace7-remove","single-program","native-writer","calibrate","precheck","handoff","cancel-wait","setup","freeze","run","audit","remove","cancel"))
    for name in ("expected-run","expected-runtime","expected-model-job","operation"):
        parser.add_argument("--"+name,required=True)
    parser.add_argument("--manifest-sha256")
    parser.add_argument("--require-request-metrics",action="store_true")
    parser.add_argument("--request-wheel-sha256")
    parser.add_argument("--require-engine-sampler",action="store_true")
    parser.add_argument("--require-geometry",action="store_true")
    args=parser.parse_args()
    extra={"mixed_bridge.py":HERE/"mixed_bridge.py","mixed-model-lock.json":HERE.parent/"control/dual-artifacts.json"}
    if args.action=="single-program":
        extra["inspect_runtime.py"]=HERE.parents[2]/"operations/inspect_runtime.py"
    if args.request_wheel_sha256:
        receipts=[f for f in (HERE.parents[2]/"wheels").glob("9460-request-metrics*.json")
                  if json.loads(f.read_bytes()).get("sha256")==args.request_wheel_sha256]
        if len(receipts)!=1:raise ValueError("one official Request candidate descriptor required")
        extra["mixed-request-lock.json"]=receipts[0]
    head,capsule=install(extra)
    cli=[args.action,"--expected-run",args.expected_run,"--expected-runtime",args.expected_runtime,
         "--expected-model-job",args.expected_model_job,"--operation",args.operation]
    if args.request_wheel_sha256:cli+=["--request-wheel-sha256",args.request_wheel_sha256]
    if args.require_engine_sampler:cli.append("--require-engine-sampler")
    if args.require_geometry:cli.append("--require-geometry")
    if args.require_request_metrics:cli.append("--require-request-metrics")
    if args.manifest_sha256:cli+=["--manifest-sha256",args.manifest_sha256]
    call([*K,"exec",head,"-c","ray-head","--",DEPLOY+"/venv/bin/python",capsule+"/mixed_bridge.py","--submit",*cli])


if __name__=="__main__":main()
