"""Read-only Linux inventory. Runs with the system Python before provisioning."""
import csv
import json
import os
import platform
import shutil
import socket
import subprocess
from pathlib import Path


def read(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def command(*args):
    try:
        result = subprocess.run(args, capture_output=True, text=True, timeout=15)
        return {"rc": result.returncode, "out": result.stdout.strip(), "err": result.stderr.strip()}
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"rc": -1, "err": str(exc), "out": ""}


def profile():
    gpu = command("nvidia-smi", "--query-gpu=index,uuid,name,memory.total,driver_version,pci.bus_id", "--format=csv,noheader,nounits")
    npu = command("npu-smi", "info", "-l")
    npu_health = command("npu-smi", "info") if npu["rc"] == 0 else None
    return {
        "machine_id": read("/etc/machine-id"), "dmi_uuid": read("/sys/class/dmi/id/product_uuid"),
        "hostname": socket.gethostname(), "system": platform.system(), "kernel": platform.release(),
        "arch": platform.machine(), "os_release": read("/etc/os-release"), "python": platform.python_version(),
        "cpu": os.cpu_count(), "meminfo": read("/proc/meminfo"), "disk_free_bytes": shutil.disk_usage(Path.home()).free,
        "network": command("ip", "-j", "address"), "rdma": command("rdma", "link"),
        "gpu": list(csv.reader(gpu["out"].splitlines(), skipinitialspace=True)) if gpu["rc"] == 0 else [],
        "gpu_probe": gpu, "npu_list": npu, "npu_health": npu_health,
        "cuda": command("nvidia-smi"), "cann": read("/usr/local/Ascend/ascend-toolkit/latest/version.cfg"),
        "ray": command("ray", "--version"), "container": command("docker", "--version"),
        "raylet": command("pgrep", "-x", "raylet"), "user_systemd": command("systemctl","--user","is-system-running"),
    }


if __name__ == "__main__":
    print(json.dumps(profile()))
