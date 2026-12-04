"""Read-only qualification adapter for whole Ascend devices. No allocation, inference or cleanup."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import platform
import re
import socket
import subprocess
import time


def require(value, reason):
    if not value:
        raise ValueError(reason)


def content(path):
    return json.loads(path.read_bytes())


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def emit(path, item):
    with path.open("x") as out:
        json.dump(item, out, indent=2)
        out.write("\n")


def scoped_pod(kube, pod_uid, pod_ip):
    matches = [p for p in kube["items"] if p["metadata"]["uid"] == pod_uid and p["status"]["podIP"] == pod_ip]
    require(len(matches) == 1, "pod must match the independent UID and IP")
    pod = matches[0]
    return dict(uid=pod_uid, pod_ip=pod_ip, host=pod["spec"]["nodeName"],
                namespace=pod["metadata"]["namespace"], name=pod["metadata"]["name"])


def discover(args):
    """Run in each owned single-device worker. Supply actual npu-smi card and chip selectors."""
    out = args.output
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    pod = scoped_pod(content(args.pods), args.pod_uid, args.pod_ip)
    local_ips = {a[4][0] for a in socket.getaddrinfo(socket.gethostname(), None)}
    require(args.pod_ip in local_ips, "not executing inside the nominated worker")
    visible = sorted(p.name for p in Path("/dev").glob("davinci[0-9]*") if re.fullmatch("davinci[0-9]+", p.name))
    require(len(visible) == 1, "single full physical device worker required")
    raw = {}
    for name, argv in (("mapping", ["info", "-m"]), ("board", ["info","-t","board","-i",str(args.card),"-c",str(args.chip)]),
                       ("usage", ["info","-t","usages","-i",str(args.card),"-c",str(args.chip)])):
        cmd = ["npu-smi", *argv]
        p = subprocess.run(cmd, capture_output=True, timeout=15)
        for suffix, data in (("stdout", p.stdout), ("stderr", p.stderr)):
            (out / f"{name}.{suffix}").write_bytes(data)
        raw[name] = dict(argv=cmd, code=p.returncode, sha256=hashlib.sha256(p.stdout).hexdigest())
        require(p.returncode == 0, "npu-smi failed: " + name)
    board = (out / "board.stdout").read_text()
    pci = re.findall(r"^\s*PCIe Bus Info\s*:\s*([\da-fA-F]{4}:[\da-fA-F]{2}:[\da-fA-F]{2}\.\d)\s*$", board, re.M)
    require(len(pci) == 1, "driver did not identify one PCI function")
    import acl
    soc = acl.get_soc_name()
    require(isinstance(soc, str) and soc.startswith("Ascend910"), "Ascend910 family required")
    require(platform.machine() in ("aarch64","arm64"), "wrong qualification architecture")
    emit(out/"device.json", dict(pod=pod, device_nodes=visible, arch=platform.machine(), soc=soc,
        card=args.card,chip=args.chip,pci=pci[0].lower(), raw=raw, pods_sha256=digest(args.pods),
        binding="requires comparison with kubelet/device-plugin physical allocation readback"))


def record_sample(ray, expected_nodes):
    nodes = {n["NodeID"]: n["Resources"].get("NPU",0) for n in ray.nodes() if n["Alive"] and n["Resources"].get("NPU",0)}
    require(nodes == dict.fromkeys(expected_nodes,1), "four expected single-NPU Ray workers must stay live")
    total = ray.cluster_resources().get("NPU")
    avail = ray.available_resources().get("NPU",0)
    require(total == 4 and avail in (0,1,2,3,4), "missing or fractional whole-NPU scheduler readback")
    return dict(unix=time.time(), monotonic=time.monotonic(), nodes=nodes, total=total, available=avail)


def watch(args):
    import ray
    require(ray.__version__ == "2.60.0", "candidate requires pinned Ray")
    require(len(set(args.node)) == len(args.node) == 4, "four actual worker Node IDs required")
    ray.init(address=args.gcs, logging_level="ERROR")
    require(ray.get_runtime_context().gcs_address == args.gcs, "different GCS")
    require(not args.stop.exists(), "choose an unused stop marker")
    with args.output.open("x") as out:
        while True:
            row = record_sample(ray, args.node)
            row["gcs"] = args.gcs
            out.write(json.dumps(row)+"\n")
            out.flush()
            if args.stop.exists():
                break
            time.sleep(2)


def cost(rows, width, start, finish):
    require(width in (1,2,4) and math.isfinite(start) and math.isfinite(finish) and start < finish, "invalid traffic interval")
    require(len(rows) >= 2 and rows[0]["unix"] <= start and rows[-1]["unix"] >= finish, "measurement window uncovered")
    keys = rows[0]["nodes"]
    require(len(keys) == 4 and set(keys.values()) == {1}, "four single-NPU Ray workers required")
    total = 0.
    traffic = 0.
    for left, right in zip(rows, rows[1:]):
        a, b = left["unix"],right["unix"]
        require(all(math.isfinite(x) for x in (a,b)) and 0 < b-a <= 8 and
                0 < right["monotonic"]-left["monotonic"] <= 8, "sample gap or nonmonotonic time")
        require(left["gcs"] == right["gcs"] and left["nodes"] == right["nodes"] == keys, "cluster changed")
        require(all(r["total"] == 4 and r["available"] == 4-width for r in (left,right)), "contaminated allocation window")
        total += (b-a)*width
        traffic += max(0., min(b,finish)-max(a,start))*width
    return dict(allocated_npu_seconds=total, traffic_window_npu_seconds=traffic, width=width, window_seconds=finish-start,
                unit="reserved whole-device seconds", source="Ray NPU resource observations")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="action",required=True)
    inv=sub.add_parser("discover")
    inv.add_argument("--pods",required=True,type=Path)
    for field in ("pod-uid","pod-ip"): inv.add_argument("--"+field,required=True)
    for field in ("card","chip"): inv.add_argument("--"+field,required=True,type=int)
    live=sub.add_parser("watch")
    live.add_argument("--node",action="append",required=True)
    live.add_argument("--gcs",required=True)
    live.add_argument("--stop",required=True,type=Path)
    audit=sub.add_parser("cost")
    audit.add_argument("--samples",required=True,type=Path)
    audit.add_argument("--run",required=True,type=Path)
    for child in (inv,live,audit): child.add_argument("--output",required=True,type=Path)
    args=parser.parse_args()
    if args.action=="discover":
        discover(args)
    elif args.action=="watch":
        watch(args)
    else:
        run=content(args.run)
        rows=[json.loads(l) for l in args.samples.read_text().splitlines()]
        metrics=cost(rows,run["replicas"],run["unix"],run["unix"]+run["arrival_seconds"]+run["drain_seconds"])
        emit(args.output,dict(**metrics,run_sha256=digest(args.run),sample_sha256=digest(args.samples)))


if __name__=="__main__":
    main()
