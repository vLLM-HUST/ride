import json,ray,socket
from pathlib import Path
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
@ray.remote(num_cpus=0)
def diag():
    import socket
    from pathlib import Path
    ports={}
    for port in [52365,18535,28534,18675,18536,28501,28675]:
        with socket.socket() as s:
            s.settimeout(.1)
            ports[port]=s.connect_ex(("127.0.0.1",port))==0
    errors=[]
    for p in Path("/tmp").glob("ride-rc-*/r/session_20*/logs/dashboard_agent*"):
        if p.is_file():
            errors.extend([str(p)+":"+line[:180] for line in p.read_text(errors="replace").splitlines() if "address already in use" in line.lower() or "failed to bind" in line.lower() or "Error:" in line][:4])
    return [socket.gethostname(),ports,errors[-12:]]
ray.init(address="auto");print("AGENT_DIAG",json.dumps(ray.get([diag.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n["NodeID"],False)).remote() for n in ray.nodes() if n["Alive"]])))
