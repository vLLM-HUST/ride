#!/usr/bin/env python3
"""Independent v0.1 API probes, standard library only. Scope is one subcheck per run."""
import argparse
from collections import Counter
import hashlib
import json
import os
import re
from pathlib import Path
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4


class CheckFailure(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise CheckFailure(message)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def base(value):
    parsed = urlsplit(value)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment):
        raise argparse.ArgumentTypeError("Supply an HTTP(S) endpoint without credentials or query")
    return value.rstrip("/")


def request(url, body, log, *, probe_timeout=None, store_body=True):
    identifier = uuid4().hex
    headers = {"X-Request-ID": identifier}
    token = os.environ.get("RIDE_VERIFY_BEARER")
    if token:
        headers["Authorization"] = "Bearer " + token
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    obs = {"url": url, "request_id": identifier, "started_at": time.time(), "payload": body}
    log.append(obs)
    start = time.monotonic()
    try:
        try:
            response = build_opener(NoRedirect()).open(Request(url, data, headers), timeout=probe_timeout)
        except HTTPError as error:
            response = error
        with response:
            obs["http_status"] = response.status
            obs["content_type"] = response.headers.get_content_type()
            obs["server_request_id"] = response.headers.get("x-request-id")
            raw = response.read().decode("utf-8")
            if store_body:
                obs["body"] = raw
            return response.status, raw
    finally:
        obs["elapsed_s"] = time.monotonic() - start


def check_completion(raw, model):
    item = json.loads(raw)
    require(item["model"] == model, "Nonstream model identity mismatch")
    choice, = item["choices"]
    require(choice["finish_reason"] in ("length", "stop"), "Incomplete nonstream result")
    text = choice["message"]["content"]
    require(isinstance(text, str) and text.strip(), "Empty nonstream result")
    usage = item["usage"]
    for key in ("prompt_tokens", "completion_tokens"):
        require(type(usage[key]) is int and usage[key] > 0, "Missing positive " + key)


def check_stream(raw, model):
    events = []
    fields = []
    for line in raw.splitlines() + [""]:
        if not line:
            if fields:
                events.append("\n".join(fields))
                fields.clear()
        elif line.startswith("data:"):
            fields.append(line[5:].lstrip(" "))
    require(events and events[-1] == "[DONE]" and events.count("[DONE]") == 1,
            "Expected one final SSE [DONE]")
    text, finished = [], False
    for event in events[:-1]:
        chunk = json.loads(event)
        require(chunk["model"] == model, "Stream model identity mismatch")
        for choice in chunk["choices"]:
            require(not finished, "Choice data after finish_reason")
            content = choice["delta"].get("content")
            if content:
                text.append(content)
            if choice.get("finish_reason") is not None:
                require(choice["finish_reason"] in ("length", "stop"), "Unexpected stream finish reason")
                finished = True
    require(finished and "".join(text).strip(), "Stream missing content or finish_reason")


def chat(args, evidence):
    log = evidence["observations"]
    require(len(args.model) == 2 and len(set(args.model)) == 2, "Supply two distinct --model IDs")
    status, raw = request(args.base_url + "/v1/models", None, log, probe_timeout=10)
    require(status == 200, f"Catalog HTTP {status}")
    require(set(args.model) <= {item["id"] for item in json.loads(raw)["data"]},
            "Expected models absent from catalog")
    payload = {"messages": [{"role": "user", "content": "Name one primary color in English."}],
               "temperature": 0, "max_tokens": 32}
    url = args.base_url + "/v1/chat/completions"
    for model in args.model:
        for stream in (False, True):
            status, raw = request(url, dict(payload, model=model, stream=stream), log)
            require(status == 200, f"{model} stream={stream} HTTP {status}")
            if stream:
                require(log[-1]["content_type"] == "text/event-stream", "Expected an SSE response")
                check_stream(raw, model)
            else:
                check_completion(raw, model)
    unknown = "ride-unknown-" + uuid4().hex
    status, raw = request(url, dict(payload, model=unknown), log)
    require(status == 404, f"Unknown model HTTP {status}")
    require(unknown in raw, "404 does not identify the rejected model")


def check_replicas(app, dep, count):
    require(app["status"] == "RUNNING" and dep["status"] == "HEALTHY", "App/deployment not ready")
    replicas = dep["replicas"]
    require(dep["target_num_replicas"] == count == len(replicas), "Replica count mismatch")
    require(all(r["state"] == "RUNNING" for r in replicas), "Replica not running")
    for field in ("replica_id", "actor_id"):
        ids = [replica.get(field) for replica in replicas]
        require(all(isinstance(x, str) and x.strip() for x in ids) and len(set(ids)) == count,
                f"Missing or duplicate {field}")


def replicas(args, evidence):
    status, raw = request(args.dashboard + "/api/serve/applications/", None,
                          evidence["observations"], probe_timeout=10, store_body=False)
    require(status == 200, f"Dashboard HTTP {status}")
    app = json.loads(raw)["applications"][args.application]
    dep = app["deployments"][args.deployment]
    observed = {"application": app["name"], "status": app["status"], "deployment": dep["name"],
                "deployment_status": dep["status"], "target_num_replicas": dep["target_num_replicas"],
                "replicas": [{k: r.get(k) for k in ("replica_id", "actor_id", "node_id", "state", "pid")}
                             for r in dep["replicas"]]}
    evidence["observations"][-1]["target"] = observed
    require(app["name"] == args.application and dep["name"] == args.deployment, "Target name mismatch")
    check_replicas(app, dep, 4)


def sample(args, evidence):
    """Create fresh request IDs on one fixed model for later replica-log attribution."""
    require(args.requests >= 4, "At least four requests are needed")
    for _ in range(args.requests):
        payload = {"model": args.model, "stream": False, "temperature": 0, "max_tokens": 16,
                   "messages": [{"role": "user", "content": "Name one color in English."}]}
        status, raw = request(args.base_url + "/v1/chat/completions", payload, evidence["observations"])
        require(status == 200, f"Completion HTTP {status}")
        check_completion(raw, args.model)


def distribution(args, evidence):
    def read_input(path):
        data = path.read_bytes()
        evidence["observations"].append({"input": str(path), "sha256": hashlib.sha256(data).hexdigest()})
        return data

    client = json.loads(read_input(args.sample))
    topology = json.loads(read_input(args.replicas))
    require(client["subcheck"] == "sample" and topology["subcheck"] == "replicas",
            "Expected sampled completions and a dashboard snapshot")
    (snapshot,) = topology["observations"]
    target = snapshot["target"]
    require(snapshot["http_status"] == 200, "Missing Dashboard readback")
    check_replicas(target, {"status": target["deployment_status"],
                           "target_num_replicas": target["target_num_replicas"],
                           "replicas": target["replicas"]}, 4)
    component = target["application"] + "_" + target["deployment"]
    require("LLMServer" in target["deployment"], "Expected LLMServer deployment access logs")
    ids = {replica["replica_id"] for replica in target["replicas"]}
    observations = client["observations"]
    require(len(observations) >= 4, "Insufficient generated requests")
    requests = {}
    for observation in observations:
        rid = observation["request_id"]
        require(re.fullmatch(r"[0-9a-f]{32}", rid) and rid not in requests, "Reused/invalid request id")
        require(observation["http_status"] == 200 and observation["payload"]["model"] == args.model,
                "Sample is not successful on the selected model")
        check_completion(observation["body"], args.model)
        requests[rid] = []
    # Ray 2.60 plain access logs: component replica request-id -- CALL chat OK duration.
    pattern = re.compile(r"(?:^|\s)" + re.escape(component)
                         + r" (\S+) (\S+) -- CALL chat OK [0-9.]+ms(?:\s|$)")
    for path in args.log:
        for line in read_input(path).decode().splitlines():
            match = pattern.search(line)
            if match and match[2] in requests:
                requests[match[2]].append(match[1])
    require(all(len(matches) == 1 for matches in requests.values()),
            "Missing or repeated request-to-replica joins")
    counts = Counter(matches[0] for matches in requests.values())
    evidence["request_to_replica"] = {rid: matches[0] for rid, matches in requests.items()}
    evidence["counts"] = counts
    require(set(counts) == ids, "Completed requests did not cover exactly the four Ready replica IDs")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="check", required=True)
    for name, fn in (("chat", chat), ("replicas", replicas),
                     ("sample", sample), ("distribution", distribution)):
        cmd = commands.add_parser(name)
        cmd.set_defaults(fn=fn)
        cmd.add_argument("--output", type=Path, required=True, help="New receipt file; parent must exist")
        if name in ("chat", "sample"):
            cmd.add_argument("--base-url", type=base, required=True, help="Serve origin and application route prefix")
            if name == "chat":
                cmd.add_argument("--model", action="append", required=True)
            else:
                cmd.add_argument("--model", required=True)
                cmd.add_argument("--requests", type=int, default=32)
        elif name == "distribution":
            cmd.add_argument("--sample", type=Path, required=True)
            cmd.add_argument("--replicas", type=Path, required=True)
            cmd.add_argument("--model", required=True)
            cmd.add_argument("--log", type=Path, action="append", required=True)
        else:
            cmd.add_argument("--dashboard", type=base, required=True)
            cmd.add_argument("--application", required=True)
            cmd.add_argument("--deployment", required=True)
    args = parser.parse_args(argv)
    evidence = {"subcheck": args.check, "observations": [], "status": "NOT_RUN",
                "g1": "NOT_ASSESSED",
                "uncovered": ["engine generation identity", "server-side cancellation",
                              "request-to-replica distribution", "release gates G0-G5"]}
    try:
        output = args.output.open("x", encoding="utf-8")
    except OSError as error:
        parser.exit(2, f"Cannot create evidence file: {error}\n")
    with output:
        try:
            args.fn(args, evidence)
            if args.check == "distribution":
                evidence["uncovered"].remove("request-to-replica distribution")
            evidence["status"] = "PASS"
        except (URLError, ConnectionError, TimeoutError, OSError) as error:
            evidence.update(status="BLOCKED", error=str(error))
        except (ValueError, KeyError, TypeError, IndexError) as error:
            evidence.update(status="FAIL", error=str(error))
        finally:
            json.dump(evidence, output, ensure_ascii=False, indent=2)
            output.write("\n")
    print(json.dumps({"subcheck": args.check, "status": evidence["status"],
                      "error": evidence.get("error"), "receipt": str(args.output)}))
    return 0 if evidence["status"] == "PASS" else 3


if __name__ == "__main__":
    sys.exit(main())
