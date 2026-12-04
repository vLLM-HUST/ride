"""Optional 9460 whole-device observations. No changes to the default GPU profile."""
import re

PROFILE = "9460-ascend"
BDF = r"[0-9a-fA-F]{4}:[0-9a-fA-F]{2}:[0-9a-fA-F]{2}\.[0-7]"


def require(ok, why):
    if not ok:
        raise ValueError(why)


def validated_hardware(devices):
    require(len(devices) == 4 and len({(d["host"], d["pci"]) for d in devices}) == 4,
            "four distinct host/PCI-bound physical accelerators required")
    require(all(d["host"] and re.fullmatch(BDF, d["pci"]) and d["soc"].startswith("Ascend910") for d in devices),
            "invalid physical NPU binding")


def inventory(ray, scope, application):
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    from measure import read, write
    pods = read(scope/"npu-pods.json")["items"]
    def observe():
        import hashlib
        import platform
        import re
        import socket
        import subprocess
        from pathlib import Path
        import acl
        import ray
        pci_pattern = r"\b[0-9a-fA-F]{4}:[0-9a-fA-F]{2}:[0-9a-fA-F]{2}\.[0-7]\b"
        devs = [p.name for p in Path("/dev").glob("davinci[0-9]*") if re.fullmatch("davinci[0-9]+",p.name)]
        raw = subprocess.check_output(["npu-smi","info"],timeout=15).decode()
        pci = {m.lower() for m in re.findall(pci_pattern,raw)}
        if platform.machine() not in {"aarch64","arm64"} or len(devs) != 1 or len(pci) != 1:
            raise ValueError("expected one unambiguous Ascend device and PCI function in this pod")
        return dict(pod=socket.gethostname(),ip=ray.util.get_node_ip_address(),node=ray.get_runtime_context().get_node_id(),
                    soc=acl.get_soc_name(),pci=pci.pop(),smi_sha256=hashlib.sha256(raw.encode()).hexdigest(),device=devs[0])
    nodes = {r["NodeID"] for r in ray.nodes() if r["Alive"] and r["Resources"].get("NPU")==1}
    require(ray.__version__=="2.60.0" and len(nodes)==4 and ray.cluster_resources().get("NPU")==4,"wrong Ray or NPU scope")
    reader=ray.remote(num_cpus=0,max_retries=0)(observe)
    rows=ray.get([reader.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n,False)).remote() for n in nodes],timeout=60)
    require({r["node"] for r in rows}==nodes,"incomplete live Ray node observation")
    for row in rows:
        bound=[p for p in pods if p["metadata"]["name"]==row["pod"] and p["status"].get("podIP")==row["ip"]]
        require(len(bound)==1,"Ray node must match one Kubernetes worker by IP and pod name")
        pod=bound[0]
        limits=[c.get("resources",{}).get("limits",{}) for c in pod["spec"]["containers"]]
        require(pod["status"]["phase"]=="Running" and sum(int(c.get("huawei.com/Ascend910",0)) for c in limits)==1,
                "one exclusive whole-device Kubernetes claim required")
        row.update(host=pod["spec"]["nodeName"],uid=pod["metadata"]["uid"],namespace=pod["metadata"]["namespace"])
    devices=sorted(({k:r[k] for k in ("host","pci","soc")} for r in rows),key=lambda d:(d["host"],d["pci"]))
    validated_hardware(devices)
    require(len({r["uid"] for r in rows})==4 and len({r["namespace"] for r in rows})==1,"pod scope drift")
    raw=dict(run=scope.name,application=application,rows=sorted(rows,key=lambda r:r["node"]))
    target=scope/"npu-attestation.json"
    # Diagnostic hashes can change as utilization changes. Only binding identity is stable.
    if target.exists():
        prev=read(target)
        def stable(data):
            return [(r["uid"],r["node"],r["host"],r["pci"],r["soc"]) for r in data["rows"]]
        require(prev["run"]==raw["run"] and prev["application"]==application and stable(prev)==stable(raw),"live NPU identity drift")
    else:
        write(target,raw)
    return dict(hardware_profile=PROFILE,npu_devices=devices)


def placement(scope, application, devices):
    from measure import read
    att=read(scope/"npu-attestation.json")
    require(att["run"]==scope.name and att["application"]==application,"wrong NPU observation")
    actual=sorted(({k:r[k] for k in ("host","pci","soc")} for r in att["rows"]),key=lambda d:(d["host"],d["pci"]))
    validated_hardware(actual)
    require(actual==devices, "observation differs from frozen hardware")
    mapping={r["node"]:r["host"] for r in att["rows"]}
    require(len(mapping)==4,"four Ray nodes required")
    return mapping


def verified_batch_hosts(folder, meta, bound):
    from measure import digest, read
    path=folder/"npu-attestation.json"
    att=read(path)
    require(meta.get("hardware_profile")==PROFILE and digest(path)==meta["npu_attestation_sha256"]
            and att["application"]==meta["application"],"wrong batch hardware observation")
    assets=sorted(({k:r[k] for k in ("host","pci","soc")} for r in att["rows"]),key=lambda d:(d["host"],d["pci"]))
    validated_hardware(assets)
    require(assets==bound["npu_devices"],"physical accelerators differ from frozen binding")
    hosts={r["node"]:r["host"] for r in att["rows"]}
    require(len(hosts)==4 and hosts==meta["physical_hosts"],"physical host attribution mismatch")
    return hosts


def crosses_hosts(width, hosts):
    return width==1 or len(set(hosts))>1
