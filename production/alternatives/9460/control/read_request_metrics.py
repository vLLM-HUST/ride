"""Read the installed Request metrics adapter against the exact owned live traffic replicas."""
import argparse
import asyncio
import json
import os
import sys
from pathlib import Path


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--expected-run",required=True)
    parser.add_argument("--service",required=True)
    parser.add_argument("--model-job",required=True)
    parser.add_argument("--request-wheel-sha256")
    parser.add_argument("--engine-sampler",action="store_true")
    parser.add_argument("--engine-geometry",action="store_true")
    args=parser.parse_args()
    base=Path("/workspace/home/ride-production-260")
    active=json.loads((base/"active.json").read_bytes())
    if active["run"]!=args.expected_run or active["dashboard"]!="http://127.0.0.1:18675":
        raise ValueError("Private target changed")
    if "/" in args.service or not args.service.startswith("ride-v01-9460-dual-qualification-"):
        raise ValueError("Use an owned qualification binding")
    key=Path(active["token_file"]).read_text().strip()
    os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=key,RAY_ADDRESS=active["gcs"])
    overlay=base/"control/request-overlays/a2d95e8a9f7b575c4aa738b0a119646e6569888c3bed4fb996dac13c01b255c2"
    binding={}
    if args.engine_geometry:
        overlay=base/"control/request-overlays"/"e34165e3f5a485ad45896c103c690ed8ef7195d773ca1c1759d28068aa1a5400"
        states=[p for p in (base/"control-state"/active["run"]).glob("*/"+args.service+"/owner.json")
                if json.loads(p.read_bytes())["job"]==args.model_job]
        owner,=states
        binding["geometry_dir"]=str(owner.parent/"engine-geometry")
    if args.engine_sampler:
        if not args.engine_geometry:raise ValueError("missing engine geometry")
        binding["engine_sampler"]="replica-registry"
        overlay=base/"control/request-overlays"/"f6c885d39c6b22dc4223664aac42c4c5c4675544225f51dd41bd6a086b1983bd"
    if args.request_wheel_sha256:
        import re
        if not args.engine_sampler or not re.fullmatch("[a-f0-9]{64}",args.request_wheel_sha256):raise ValueError("invalid bound sampler")
        overlay=base/"control/request-overlays"/args.request_wheel_sha256
    sys.path.insert(0,str(overlay))
    import requests
    from thunderagent_controller_mod.ride_managed.ray_metrics import RayServeMetricsClient
    from thunderagent_controller_mod.observability.identity import implementation_hashes
    with requests.Session() as http:
        http.trust_env=False
        http.headers["Authorization"]="Bearer "+key
        row=http.get(active["dashboard"]+"/api/jobs/"+args.model_job,timeout=8)
        row.raise_for_status()
        job=row.json()
        if job["submission_id"]!=args.model_job or job["status"]!="RUNNING":raise ValueError("No live owned model Job")
        data=http.get(active["dashboard"]+"/api/serve/applications/",timeout=8)
        data.raise_for_status()
        application=args.service+"-"+job["job_id"];app=data.json()["applications"][application]
        if app["route_prefix"]!="/"+args.service or app["status"]!="RUNNING":raise ValueError("Model route changed")
        deployment="LLMServer:qwen-7b"
        if app["deployments"][deployment]["status"]!="HEALTHY":raise ValueError("No healthy traffic model")
        endpoint="http://127.0.0.1:18671/"+args.service
        # Independent user-facing readiness. Do not forward the dashboard capability to inference.
        with requests.Session() as inference:
            inference.trust_env=False
            catalog=inference.get(endpoint+"/v1/models",timeout=8)
            catalog.raise_for_status()
            models=sorted(m["id"] for m in catalog.json()["data"])
        if models!=["qwen-0.5b","qwen-7b"]:raise ValueError("Wrong model catalog behind the native endpoint")
    client=RayServeMetricsClient(endpoint,dict(type="ray-serve-vllm",dashboard=active["dashboard"],
                                  gcs=active["gcs"],application=application,deployment=deployment,model="qwen-7b",**binding))
    healthy=asyncio.run(client.fetch_metrics())
    print(json.dumps(dict(run=active["run"],job=args.model_job,application=application,healthy=healthy,
                          native_model_catalog_ready=True,models=models,native_inference_endpoint=endpoint,
                          request_telemetry_ready=healthy,
                          source_sha256=implementation_hashes()["ray_metrics.py"],state=client.to_dict())))


if __name__=="__main__":main()
