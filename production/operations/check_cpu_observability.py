"""Exercise loss and recovery alerts on a private CPU Ray Serve instance (no LLM)."""
import json
import os
import secrets
import socket
import sys
import tempfile
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

from inspect_runtime import snapshot


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        return sock.getsockname()[1]


def main():
    output=Path(sys.argv[1])
    os.environ.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=secrets.token_hex(32),
                      RAY_USAGE_STATS_ENABLED="0",NO_PROXY="127.0.0.1,localhost")
    import ray
    from ray import serve
    from ray.job_submission import JobSubmissionClient
    from ride.runtime import Runtime
    from ride.server import handler
    assert ray.__version__=="2.60.0"
    with tempfile.TemporaryDirectory(prefix="ridep7-",dir="/tmp") as directory:
        key=Path(directory)/"token";key.write_text(os.environ["RAY_AUTH_TOKEN"]);key.chmod(0o600)
        context=ray.init(address="local",num_cpus=2,num_gpus=0,include_dashboard=True,dashboard_port=port(),
                         _node_ip_address="127.0.0.1",_temp_dir=directory,log_to_driver=False)
        dash="http://"+context.address_info["webui_url"]
        config=dict(workspace="p7-cpu",state_file=directory+"/state.json",production_writes=True,management_token_file=str(key))
        runtime=Runtime(config, JobSubmissionClient(dash,headers={"Authorization":"Bearer "+key.read_text()}))
        with ThreadingHTTPServer(("127.0.0.1",0),handler(config,runtime)) as server:
            task=threading.Thread(target=server.serve_forever,daemon=True);task.start()
            cfg=dict(workspace="p7-cpu",application="p7-probe",controllers=[],model_services=[],deployments=["Echo"],
                     management={"endpoint":"http://127.0.0.1:"+str(server.server_port)},dashboard={"endpoint":dash,"token_file":str(key)})
            try:
                serve.start(http_options={"host":"127.0.0.1","port":port()})
                @serve.deployment(num_replicas=1,ray_actor_options={"num_cpus":0.1})
                class Echo:
                    def __call__(self):
                        return "healthy"
                before=snapshot(cfg)
                handle=serve.run(Echo.bind(),name=cfg["application"],route_prefix="/p7")
                assert handle.remote().result()=="healthy"
                after=snapshot(cfg)
                serve.delete(cfg["application"])
                removed=snapshot(cfg)
                assert {a["alert"] for a in before["alerts"]}=={"application_unavailable","deployment_capacity_unhealthy"}
                assert not after["alerts"] and after["deployments"]["Echo"]["ready"]==1
                assert removed["alerts"]==before["alerts"]
                output.write_text(json.dumps(dict(scope="private CPU real Ray Serve, Echo deployment",before=before,ready=after,removed=removed),indent=2)+"\n")
            finally:
                serve.shutdown();server.shutdown();task.join();runtime.close();ray.shutdown()


if __name__=="__main__":
    main()
