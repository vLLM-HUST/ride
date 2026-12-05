"""Check shipped bytes and request-local lifecycle using a fresh wheel extraction."""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import zipfile

import httpx


def digest(data):
    return hashlib.sha256(data).hexdigest()


async def exercise():
    from thunderagent_controller_mod.serving.request_id import ModelRequestID, model_request_hook

    target = "http://one.invalid/model"
    hook = model_request_hook([target])
    ready = asyncio.Event()
    release = asyncio.Event()
    observations = {}

    async def probe(url, method):
        request = httpx.Request(method, url)
        await hook(request)
        return request.headers.get("X-Request-ID")

    async def app(scope, receive, send):
        key = scope["test"]
        reads = []
        observations[key] = reads
        reads.append(await probe(target + "/v1/chat/completions", "POST"))
        reads.append(await probe(target + "/v1/chat/completions", "GET"))
        reads.append(await probe(target + "/metrics", "POST"))
        reads.append(await probe("http://other.invalid/model/v1/chat/completions", "POST"))
        if key == "cancel":
            ready.set()
            await release.wait()
        reads.append(await probe(target + "/v1/completions", "POST"))

    middleware = ModelRequestID(app)

    async def dispatch(key, value):
        headers = [(b'x-request-id', value.encode())] if value is not None else []
        try:
            await middleware(dict(type="http", method="POST", path="/v1/chat/completions",
                                  headers=headers, test=key), None, None)
        finally:
            observations[key + "_outside"] = await probe(target + "/v1/completions", "POST")

    canceled = asyncio.create_task(dispatch("cancel", "first.one"))
    await ready.wait()
    await asyncio.gather(dispatch("concurrent", "second:two"), dispatch("absent", None))
    canceled.cancel()
    try:
        await canceled
    except asyncio.CancelledError:
        pass
    assert observations["cancel"] == ["first.one", None, None, None]
    assert observations["concurrent"] == ["second:two", None, None, None, "second:two"]
    assert observations["absent"] == [None] * 5
    assert all(v is None for k, v in observations.items() if k.endswith("_outside"))
    return observations


def main():
    p = argparse.ArgumentParser()
    p.add_argument("controller", type=Path)
    args = p.parse_args()
    wheels = Path(__file__).resolve().parents[4] / "wheels"
    descriptor = json.loads((wheels / "9460-request-metrics7.json").read_text())
    path = wheels / descriptor["wheel"]
    assert digest(path.read_bytes()) == descriptor["sha256"]
    with tempfile.TemporaryDirectory() as tmp, zipfile.ZipFile(path) as wheel:
        wheel.extractall(tmp)
        package = Path(tmp) / "thunderagent_controller_mod"
        paths = sorted(package.rglob("*.py"))
        for source in paths:
            rel = source.relative_to(tmp).as_posix()
            reference = subprocess.check_output(["git", "-C", str(args.controller), "show",
                                                 descriptor["source_commit"] + ":src/" + rel])
            assert source.read_bytes() == reference, rel
        sys.path.insert(0, tmp)
        import thunderagent_controller_mod
        assert Path(thunderagent_controller_mod.__file__).is_relative_to(tmp)
        results = asyncio.run(exercise())
        print(json.dumps(dict(wheel_sha256=descriptor["sha256"], source=descriptor["source_commit"],
                              python_files_compared=len(paths), header_observations=results), indent=2))


if __name__ == "__main__":
    main()
