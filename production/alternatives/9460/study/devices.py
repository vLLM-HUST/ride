"""Match the visible NPU and driver process table to the owned pod and physical-host binding."""
import hashlib
import re

PCI=re.compile(r"\b[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]\b",re.I)


def parse_table(raw):
    pci=set(x.lower() for x in PCI.findall(raw))
    if len(pci)!=1:raise ValueError("expected one visible PCI function")
    lines=raw.splitlines()
    header,=[i for i,line in enumerate(lines) if "Process id" in line and "Process memory(MB)" in line and "Process id in container" in line]
    rows=[line.strip().strip("|").strip() for line in lines[header+1:] if line.strip().startswith("|")]
    if len(rows)==1 and re.fullmatch(r"No running processes found in NPU \d+",rows[0]):
        processes=[]
    else:
        if not rows:raise ValueError("missing device process readback")
        processes=[]
        for row in rows:
            card_and_chip,host_pid,name,mem,pid=[v.strip() for v in row.split("|")]
            if not re.fullmatch(r"\d+\s+\d+",card_and_chip) or not name or not all(x.isdigit() for x in (host_pid,mem,pid)):
                raise ValueError("unrecognized device process row")
            processes.append(dict(host_pid=int(host_pid),container_pid=int(pid),name=name,memory_mb=int(mem)))
    return dict(pci=pci.pop(),processes=processes,raw=raw,raw_sha256=hashlib.sha256(raw.encode()).hexdigest())


def physical(ray,pods,devices):
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    def observe():
        import socket,subprocess
        import ray
        return {"node":ray.get_runtime_context().get_node_id(),"pod":socket.gethostname(),
                "ip":ray.util.get_node_ip_address(),"raw":subprocess.check_output(["npu-smi","info"],text=True,timeout=12)}
    nodes={n["NodeID"] for n in ray.nodes() if n["Alive"] and n["Resources"].get("NPU")==1}
    if len(nodes)!=4:raise ValueError("four live NPU nodes required")
    reader=ray.remote(num_cpus=0,max_retries=0)(observe)
    rows=ray.get([reader.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n,False)).remote() for n in nodes],timeout=45)
    if {r["node"] for r in rows}!=nodes:raise ValueError("incomplete worker sample")
    for r in rows:
        pod,=[p for p in pods["items"] if p["metadata"]["name"]==r["pod"] and p["status"]["podIP"]==r["ip"]]
        r.update(parse_table(r["raw"]),host=pod["spec"]["nodeName"],uid=pod["metadata"]["uid"])
    if {(r["host"],r["pci"]) for r in rows}!={(d["host"],d["pci"]) for d in devices}:
        raise ValueError("NPU identity changed since calibration")
    return sorted(rows,key=lambda r:(r["host"],r["pci"]))
