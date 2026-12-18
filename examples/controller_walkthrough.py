"""CPU only. Run after installing both example plugins. No cluster required."""

from contextlib import ExitStack, contextmanager
from hashlib import sha256
import json
from pathlib import Path
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time
from urllib.error import URLError

from ride import sdk
from ride.mock_vllm import server


def endpoint():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return f"http://127.0.0.1:{s.getsockname()[1]}"


@contextmanager
def model():
    with server("127.0.0.1", 0) as http:
        thread = threading.Thread(target=http.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{http.server_port}"
        finally:
            http.shutdown()
            thread.join()


def wait(read, label):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            if read():
                return
        except URLError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"Timed out waiting for {label}")


def run(root, cleanup):
    address = endpoint()
    manager = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "ride",
            "start",
            "--executor",
            "local",
            "--listen",
            address.removeprefix("http://"),
            "--workspace",
            "walkthrough",
            "--state-file",
            str(root / "management.json"),
        ]
    )
    cleanup.callback(manager.wait, timeout=8)
    cleanup.callback(manager.terminate)
    wait(lambda: sdk.PeerClient(address, timeout=2).get("/healthz"), "manager")

    def cli(action, *args):
        command = ["ride", action, "controller", *args, "--address", address]
        print("+", *command, flush=True)
        return json.loads(subprocess.check_output(command, text=True, timeout=20))

    def start(name, role, **policy):
        url = endpoint()
        config = dict(
            schema="ride.controller/v1",
            role=role,
            id=name,
            endpoint=url,
            state_file=str(root / f"{name}.db"),
            **policy,
        )
        path = root / f"{name}.json"
        path.write_text(json.dumps(config))
        digest = sha256(path.read_bytes()).hexdigest()
        spec = root / f"{name}.instance.json"
        spec.write_text(
            json.dumps(
                dict(configuration=str(path), configuration_sha256=digest, endpoint=url)
            )
        )
        cli("start", role, "--name", name, "--config", str(spec))
        cleanup.callback(cli, "stop", name)
        wait(lambda: cli("describe", name)["ready"], name)
        client = sdk.PeerClient(url, timeout=5)
        identity = client.get("/identity")
        if (identity["id"], identity["configuration_sha256"]) != (name, digest):
            raise RuntimeError(identity)
        return client

    a, b = [cleanup.enter_context(model()) for _ in range(2)]
    router = start("router", "course-starter", backends=[a, b])
    limiter = start("limiter", "demo", backend=router.endpoint, max_concurrency=1)
    for seq, target in enumerate([a, b, a, b], 1):
        answer = limiter.post(
            "/v1/chat/completions",
            dict(model="mock-vllm", messages=[dict(role="user", content="hello")]),
        )
        status = router.get("/status")
        print(f"#{seq} -> {status['last_backend']} -> {answer['id']}")
        if (
            status["last_backend"] != target
            or answer["id"] != f"mock-{(seq + 1) // 2}"
            or answer["ride_evidence_type"] != "mock"
        ):
            raise RuntimeError("Unexpected route or receipt")
    if (
        router.get("/status")["per_backend"] != {a: 2, b: 2}
        or limiter.get("/status")["completed"] != 4
    ):
        raise RuntimeError("Incomplete request counts")
    previous = cli("describe", "limiter")["job_id"]
    cli("stop", "limiter")
    if (
        cli("describe", "limiter")["job_status"] != "STOPPED"
        or not cli("describe", "router")["ready"]
    ):
        raise RuntimeError("Stop isolation failed")
    if cli("start", "limiter")["job_id"] == previous:
        raise RuntimeError("Expected a new process")
    wait(lambda: cli("describe", "limiter")["ready"], "restarted limiter")
    result = limiter.post(
        "/v1/chat/completions",
        dict(model="mock-vllm", messages=[dict(role="user", content="again")]),
    )
    if result["id"] != "mock-3" or router.get("/status")["last_backend"] != a:
        raise RuntimeError("Unexpected restart receipt")
    print("#5 after restart ->", a, result["id"])


if __name__ == "__main__":
    print("SDK", sdk.__file__, "protocol", sdk.PROTOCOL_VERSION)
    with TemporaryDirectory() as work, ExitStack() as cleanup:
        run(Path(work).resolve(), cleanup)
    print("PASS · local RIDE + two controllers + two CPU fixtures")
