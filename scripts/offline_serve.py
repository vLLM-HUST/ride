"""Dedicated single-host, offline RIDE driver. The profile is trusted executable code."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import signal
import socket
import subprocess
import sys
import tarfile
import time
import urllib.request


def verify(root, files):
    for name, digest in files.items():
        path = (root / name).resolve()
        if not path.is_relative_to(root) or not path.is_file():
            raise ValueError(f"Missing or external profile file: {name}")
        with path.open("rb") as f:
            if hashlib.file_digest(f, "sha256").hexdigest() != digest:
                raise ValueError(f"Digest mismatch: {name}")


def check_images(rows, replicas):
    if len(rows) != replicas or len({r.get("replica") for r in rows}) != replicas:
        raise ValueError("Expected one image from every replica")
    for r in rows:
        if (not r.get("replica") or r.get("status") != 200 or r.get("ok") is not True
                or not re.fullmatch("[0-9a-f]{64}", r.get("rgb_sha256") or "")):
            raise ValueError("Invalid image receipt")


def event(phase, **details):
    data = dict(phase=phase, at=time.time(), pid=os.getpid(), **details)
    raw = json.dumps(data, sort_keys=True)
    print("RIDE_OFFLINE", raw, flush=True)
    with Path("events.jsonl").open("a") as f:
        print(raw, file=f)
    tmp = Path("state.tmp")
    tmp.write_text(raw)
    tmp.replace("state.json")


def command(*args, timeout=600):
    subprocess.run(list(map(str, args)), check=True, timeout=timeout, stdin=subprocess.DEVNULL)


def install(root, cfg):
    if not cfg["benchmark"] or cfg["replicas"] < 1:
        raise ValueError("Empty profile")
    if platform.machine() != cfg["machine"] or list(sys.version_info[:2]) != cfg["python"]:
        raise RuntimeError("Profile architecture or Python version mismatch")
    if not {"offline.tar", "prepare.sh", "application.py"} <= cfg["files"].keys():
        raise ValueError("Incomplete offline profile")
    verify(root, cfg["files"])
    with tarfile.open("offline.tar", "r:") as archive:
        for entry in archive:
            if not entry.isfile() or not re.fullmatch(
                    r"(?:control|engine)/[a-zA-Z0-9_.+-]+\.whl|wheels\.sha256", entry.name):
                raise ValueError("Unexpected wheel archive entry")
        archive.extractall(path="packages", filter="data")
    for name, folder in [("control-env", "control"), ("env", "engine")]:
        wheels = sorted(Path("packages", folder).glob("*.whl"))
        if not wheels:
            raise ValueError("Empty wheel set")
        options = ["--system-site-packages"] if folder == "engine" else []
        command(sys.executable, "-I", "-m", "venv", *options, name)
        python = root / name / "bin/python"
        command(python, "-I", "-m", "pip", "--isolated", "install", "--no-index",
                "--no-deps", "--no-compile", "--no-cache-dir", *wheels)
        if folder == "control":
            command(python, "-I", "-m", "pip", "check")
    command("bash", "-e", "prepare.sh")
    event("installed")


def wait_for_app(serve, name, port, timeout):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        app = serve.status().applications.get(name)
        if app:
            if app.status.value == "DEPLOY_FAILED":
                raise RuntimeError("Replica deployment failed")
            if app.status.value == "RUNNING":
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/models", timeout=10) as r:
                    if json.load(r)["ride"]["job_id"] != name:
                        raise RuntimeError("Foreign application")
                return
        time.sleep(5)
    raise TimeoutError("Serve deployment")


def run(root, cfg, action):
    import ray
    from ray import serve
    from ray._private.authentication.authentication_token_setup import generate_and_save_token
    import application

    if ray.__version__ != cfg["ray_version"]:
        raise RuntimeError("Unexpected Ray version")
    count, port = cfg["replicas"], cfg["port"]
    generate_and_save_token()
    try:
        ctx = ray.init(address="local", _node_ip_address="127.0.0.1", include_dashboard=False,
                       num_cpus=cfg["cpus"], resources={"NPU": count}, object_store_memory=2 << 30)
        os.environ["RAY_ADDRESS"] = ctx.address_info["gcs_address"]
        node, = [n for n in ray.nodes() if n["Alive"]]
        if node["Resources"].get("NPU") != count:
            raise RuntimeError("Unexpected inventory")
        command(root / "control-env/bin/ray", "status", timeout=40)
        serve.start(proxy_location="HeadOnly", http_options={
            "host": "127.0.0.1", "port": port, "request_timeout_s": None})
        event("ray_ready", version=ray.__version__, devices=count)
        application.stage()
        modes = cfg["benchmark"] if action == "offline-benchmark" else [cfg["service"]]
        for mode in modes:
            event("starting", mode=mode)
            app = application.build(serve, node["NodeManagerAddress"], mode)
            if app is not None:
                name = "ride-" + mode + "-" + str(os.getpid())
                serve.run_many([serve.RunTarget(target=app, name=name, route_prefix="/")],
                               wait_for_ingress_deployment_creation=False,
                               wait_for_applications_running=False)
                wait_for_app(serve, name, port, cfg["timeout"])
            elif action != "offline-benchmark":
                raise ValueError("Service mode requires a Serve application")
            probe = application.probe(mode)
            check_images(probe, count)
            event("images_verified", mode=mode, replicas=count)
            if action == "offline-serve":
                event("serving", mode=mode, port=port, application=name)
                while not Path("evaluate.request").exists():
                    time.sleep(2)
                    if serve.status().applications[name].status.value != "RUNNING":
                        raise RuntimeError("Application unhealthy")
                request = json.loads(Path("evaluate.request").read_text())
                if request != {"application": name} or cfg["benchmark"][0] != mode:
                    raise RuntimeError("Invalid benchmark transition")
                modes.extend(cfg["benchmark"][1:])
                action = "offline-benchmark"
                event("evaluating", mode=mode)
            if action == "offline-fleet":
                command(root / "env/bin/python", "-u", "ride_fleet.py", timeout=1400)
            else:
                application.measure(mode)
            event("measured", mode=mode)
            if app is not None:
                serve.delete(name)
                for _ in range(60):
                    if ray.available_resources().get("NPU", 0) == count:
                        break
                    time.sleep(2)
                else:
                    raise RuntimeError("Devices not released")
        application.verify_results(modes)
    finally:
        if ray.is_initialized():
            try:
                serve.shutdown()
            finally:
                ray.shutdown()
    event("benchmark_complete", modes=modes)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["offline-serve", "offline-benchmark", "offline-status", "offline-fleet"])
    p.add_argument("directory", type=Path)
    args = p.parse_args()
    root = args.directory.resolve(strict=True)
    os.chdir(root)
    os.umask(0o077)
    cfg = json.loads(Path("profile.json").read_text())
    if args.action == "offline-status":
        state = json.loads(Path("state.json").read_text())
        print(json.dumps(state))
        if state["phase"] == "serving":
            wait_url = "http://127.0.0.1:%d/v1/models" % state["port"]
            with urllib.request.urlopen(wait_url, timeout=5) as r:
                if json.load(r)["ride"]["job_id"] != state["application"]:
                    raise RuntimeError("Service identity mismatch")
        elif state["phase"] != "benchmark_complete":
            raise SystemExit(3)
        return
    # The installer re-execs this driver after writing its own installed state.
    if os.environ.pop("RIDE_OFFLINE_CHILD", None) == str(root) and sys.prefix == str(root / "control-env"):
        sys.path.insert(0, str(root))
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
        try:
            run(root, cfg, args.action)
        except BaseException as e:
            event("failed", error=type(e).__name__)
            raise
        return
    if args.action == "offline-benchmark" and Path("state.json").is_file():
        state = json.loads(Path("state.json").read_text())
        if state["phase"] != "serving" or cfg["benchmark"][0] != state["mode"]:
            raise RuntimeError("No matching resident service to benchmark")
        check_url = "http://127.0.0.1:%d/v1/models" % state["port"]
        with urllib.request.urlopen(check_url, timeout=5) as r:
            if json.load(r)["ride"]["job_id"] != state["application"]:
                raise RuntimeError("Service identity mismatch")
        with Path("benchmark.tmp").open("x") as f:
            json.dump({"application": state["application"]}, f)
        os.link("benchmark.tmp", "evaluate.request")
        print("Benchmark requested. Check offline-status for completion.")
        return
    with Path("run.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if Path("state.json").exists():
            raise RuntimeError("Existing run. Check offline-status or choose a fresh directory")
        if Path("evaluate.request").exists() or Path("packages").exists():
            raise RuntimeError("Stale run directory")
        event("preflight", action=args.action)
        try:
            for key in ("RAY_ADDRESS", "RAY_AUTH_TOKEN", "RAY_AUTH_TOKEN_PATH", "RAY_API_SERVER_ADDRESS"):
                os.environ.pop(key, None)
            (root / "home").mkdir(exist_ok=True, mode=0o700)
            os.environ.update(HOME=str(root / "home"), RAY_AUTH_MODE="token", RAY_USAGE_STATS_ENABLED="0",
                              RAY_DEDUP_LOGS="0", NO_PROXY="127.0.0.1,localhost", no_proxy="127.0.0.1,localhost",
                              PIP_NO_INDEX="1", PIP_DISABLE_PIP_VERSION_CHECK="1")
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", cfg["port"]))
            install(root, cfg)
            os.environ.update(RIDE_OFFLINE_CHILD=str(root),
                              PATH=str(root / "control-env/bin") + ":" + os.environ["PATH"])
            os.set_inheritable(lock.fileno(), True)
            os.execv(root / "control-env/bin/python",
                     [str(root / "control-env/bin/python"), "-u", str(Path(__file__).resolve()), args.action, str(root)])
        except BaseException as e:
            event("failed", error=type(e).__name__)
            raise


if __name__ == "__main__":
    main()
