"""Disconnect a live SSE request and correlate its ID to the target replica's vLLM abort log."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import time
import uuid

import requests

from measure import check, read
from model_deployments import at_route


def record(output, event, **fields):
    with (output / "events.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(dict(event=event, unix=time.time(), **fields), ensure_ascii=False) + "\n")


def abort_record(raw, request_id, response_id):
    """Return only the engine diagnostic fragment; never export arbitrary raw log context."""
    text = re.sub(r"\x1b\[[0-9;]*m", "", raw)
    # The pinned upstream logs this exact plural form after abort_requests_async.
    match = re.search(r"\basync_llm\.py:(\d+)\]\s+(Aborted request\(s\) ([\w.,-]+)\.)\s*$", text)
    if not match:
        return None
    for candidate in match[3].split(","):
        if any(re.fullmatch(re.escape(base) + r"(?:-[0-9a-f]{8})?", candidate)
               for base in {request_id, response_id}):
            # Only disclose our own ID when the engine batched multiple cancellations.
            return dict(source="async_llm.py", line=int(match[1]), engine_request_id=candidate,
                        message="Aborted request(s) " + candidate + ".",
                        raw_sha256=hashlib.sha256(raw.encode()).hexdigest())
    return None


def inspect_logs(replicas, request_id, response_id):
    import ray
    from ray._private.worker import _global_node
    logs = Path(_global_node.get_session_dir_path()) / "logs"
    matches, scanned = [], []
    for rid, pid in replicas:
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", rid) or not isinstance(pid, int) or pid <= 0:
            raise ValueError("invalid replica binding")
        paths = set(logs.glob(f"worker-*-{pid}.out*")) | set(logs.glob(f"worker-*-{pid}.err*"))
        paths.update((logs / "serve").rglob(f"*{rid}*"))
        for path in sorted(paths):
            if path.is_symlink() or not path.is_file() or path.suffix == ".gz":
                continue
            rel = str(path.relative_to(logs))
            scanned.append(rel)
            with path.open(errors="replace") as f:
                for n, raw in enumerate(f, 1):
                    if request_id not in raw:
                        continue
                    found = abort_record(raw, request_id, response_id)
                    if found:
                        matches.append(dict(replica=rid, pid=pid, path=rel, log_line=n, **found))
    return dict(node=ray.get_runtime_context().get_node_id(), scanned=scanned, matches=matches)


def chunks(response):
    for line in response.iter_lines(chunk_size=1, decode_unicode=False):
        if not line or line.startswith(b":"):
            continue
        check(line.startswith(b"data:"), "invalid SSE frame")
        payload = line[5:].strip()
        yield None if payload == b"[DONE]" else json.loads(payload)


def body(model, request_id, stream, *, cancel=False):
    result = dict(model=model, request_id=request_id, stream=stream, temperature=0,
                  messages=[dict(role="user", content="List one hundred cities, one per line." if cancel else "Name a planet.")],
                  max_tokens=512 if cancel else 24)
    if stream:
        result["stream_options"] = {"include_usage": True}
    return result


def probe_generation(http, url, model, stream, output, *, cancel=False):
    rid = "ride-p3-" + uuid.uuid4().hex
    record(output, "submitted", model=model, request_id=rid, stream=stream, cancel=cancel)
    with http.post(url, json=body(model, rid, stream, cancel=cancel), headers={"X-Request-Id": rid},
                   stream=stream, timeout=None) as response:
        check(response.status_code == 200, f"generation HTTP {response.status_code}")
        if not stream:
            row = response.json()
            check(row["model"] == model and row["choices"][0]["message"]["content"] and
                  row["usage"]["completion_tokens"] > 0, "incomplete nonstreaming response")
            record(output, "response", request_id=rid, model=model, body=row)
            return
        content, done, ended, usage, response_id = False, False, False, None, None
        for row in chunks(response):
            if row is None:
                done = True
                break
            check(row["model"] == model, "stream model mismatch")
            if response_id is None:
                response_id = row["id"]
            check(response_id == row["id"], "stream response identity changed")
            record(output, "sse", request_id=rid, model=model, body=row)
            if row.get("choices"):
                ch = row["choices"][0]
                content |= bool(ch["delta"].get("content"))
                ended |= ch.get("finish_reason") is not None
            if row.get("usage"):
                usage = row["usage"]
            if cancel and content:
                check(not ended and response_id in {rid, "chatcmpl-" + rid}, "stream ended early or request ID unbound")
                break
        if cancel:
            check(content and not done and not ended, "disconnect did not interrupt an open generation")
        else:
            check(done and content and ended and usage and usage["completion_tokens"] > 0, "stream incomplete")
    if cancel:
        record(output, "client_closed", request_id=rid, response_id=response_id, model=model)
        return rid, response_id
    record(output, "done", model=model, request_id=rid, usage=usage)


def run(output, seconds):
    import ray
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    scope = Path(os.environ["RIDE_RUN_DIR"]).resolve()
    ready = read(scope / "ready.json")
    check(ready["run"] == scope.name and ready["endpoint"] == os.environ["RIDE_MODEL_URL"] and
          ready["dashboard"] == os.environ["RIDE_DASHBOARD_URL"], "service identity drift")
    check(output.resolve().is_relative_to(scope / "results") and not output.exists(), "use a new owned results path")
    output.mkdir(mode=0o700, parents=True)
    session = requests.Session()
    session.trust_env = False
    url = ready["endpoint"] + "/v1/chat/completions"
    try:
        cat = session.get(ready["endpoint"] + "/v1/models", timeout=8)
        cat.raise_for_status()
        models = sorted(m["id"] for m in cat.json()["data"])
        check(set(models) == set(ready["models"]) and len(models) == len(set(models)) == 2, "need both current models")
        model = models[0]
        headers = {"Authorization": "Bearer " + os.environ["RAY_AUTH_TOKEN"]}
        resp = session.get(ready["dashboard"] + "/api/serve/applications/", headers=headers, timeout=8)
        resp.raise_for_status()
        apps = resp.json()["applications"]
        model_keys = at_route(apps,ready["application"],ready["endpoint"],models)
        dep = apps[ready["application"]]["deployments"][model_keys[model]]
        replicas = [r for r in dep["replicas"] if r["state"] == "RUNNING"]
        check(replicas and all(r["node_id"] and r["actor_id"] and r["pid"] for r in replicas), "no live replica binding")
        record(output, "binding", run=scope.name, application=ready["application"], model=model,
               model_job=ready["job"], catalog=models, deployments=model_keys, replicas=[{k:r[k] for k in ("replica_id","actor_id","node_id","pid")} for r in replicas])
        rid, response_id = probe_generation(session, url, model, True, output, cancel=True)
        for m in models:
            for streaming in (True, False):
                probe_generation(session, url, m, streaming, output)
        missing = "ride-absent-" + uuid.uuid4().hex
        reject = session.post(url, json=body(missing, uuid.uuid4().hex, False), timeout=None)
        error_body = reject.json()
        detail = error_body.get("error", error_body.get("detail", error_body))
        message = detail.get("message") if isinstance(detail, dict) else detail
        record(output, "unknown_model", status=reject.status_code, model=missing, error=message)
        check(reject.status_code in {400, 404} and isinstance(message, str) and missing in message,
              "missing model not rejected")
        gcs = read(scope / "head.json")
        ray.init(address=gcs, ignore_reinit_error=True, logging_level="ERROR")
        check(ray.get_runtime_context().gcs_address == gcs, "wrong Ray session")
        worker = ray.remote(num_cpus=0, max_retries=0)(inspect_logs)
        groups = {}
        for r in replicas:
            groups.setdefault(r["node_id"], []).append((r["replica_id"], r["pid"]))
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            refs = [worker.options(scheduling_strategy=NodeAffinitySchedulingStrategy(n, False)).remote(rs, rid, response_id)
                    for n, rs in groups.items()]
            rows = ray.get(refs, timeout=max(1, deadline-time.monotonic()))
            check({r["node"] for r in rows} == set(groups), "incomplete node log search")
            record(output, "engine_log_readback", rows=rows, request_id=rid)
            if any(r["matches"] for r in rows):
                record(output, "pass", scope="engine abort submission and four subsequent model calls")
                return
            time.sleep(1)
        raise ValueError("No request-bound vLLM abort record in the target replica logs")
    except Exception as e:
        record(output, "failed", error_class=type(e).__name__)
        raise
    finally:
        session.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--observation-seconds", type=int, default=45)
    args = parser.parse_args()
    check(1 <= args.observation_seconds <= 180, "invalid log observation budget")
    run(args.output, args.observation_seconds)
