"""Single-host serial replica benchmark. Simulated work only with explicit --smoke."""

import multiprocessing as mp, os, sys, json, time, random, queue, hashlib, io, traceback
from pathlib import Path

T = time.monotonic_ns


def worker(r, q, out, state, lock, smoke):
    try:
        if not smoke:
            os.environ.update(U3_DEVICE=str(r), TORCH_DEVICE_BACKEND_AUTOLOAD="1")
            os.sched_setaffinity(0, range(120 + 4 * r, 124 + 4 * r))
            import model as u, torch

            u.start()
            assert torch.npu.current_device() == r
            u.m.requires_grad_(False)
        out.put(("ready", r, T(), os.getpid()))
        while True:
            job = q.get()
            if job is None:
                break
            name, i, seed = job
            marks = []

            def mark(phase):
                with lock:
                    now = T()
                    marks.append(now)
                    state[4 * r : 4 * r + 4] = (
                        [i, phase, marks[0], now] if phase else [-1, 0, 0, now]
                    )

            mark(1)
            if smoke:
                for phase in range(2, 14):
                    time.sleep(0.0001)
                    mark(phase)
                png = bytes(str(seed), "ascii")
                codes = png
            else:
                with torch.no_grad():
                    a = u.Adapter(u.prompts[i % 8], seed)
                    fun = a.forward_guided_logits

                    def forward(*args, **kw):
                        v = fun(*args, **kw)
                        mark(2 + len(a.calls))
                        return v

                    a.forward_guided_logits = forward
                    mark(2)
                    (tr,) = u.sampling.on_device(
                        a,
                        a.st,
                        seeds=[seed],
                        num_steps=8,
                        cfg_scale=4.0,
                        temperature=1.0,
                        record_step_top1=True,
                        record_step_entropy=True,
                    )
                    u.sync()
                    assert len(a.calls) == 8
                    mark(11)
                    codes = tr.final_ids.tobytes()
                    a.st.latents = (
                        torch.tensor(tr.final_ids, dtype=torch.long, device="npu")[None]
                        + a.lo
                    )
                    im = u.direct_rgb(u.svc, a.st)
                    u.sync()
                    mark(12)
                    buf = io.BytesIO()
                    im.save(buf, format="PNG", compress_level=1)
                    png = buf.getvalue()
                    mark(13)
            sha = hashlib.sha256(png).hexdigest()
            if not smoke:
                try:
                    with open(sha + ".png", "xb") as f:
                        f.write(png)
                except FileExistsError:
                    pass
            mark(0)
            out.put(
                (
                    "done",
                    name,
                    i,
                    r,
                    marks,
                    sha,
                    hashlib.sha256(codes).hexdigest(),
                    len(png),
                    T(),
                )
            )
    except BaseException:
        out.put(("error", r, traceback.format_exc()))
        raise
    finally:
        if not smoke and "u" in locals() and hasattr(u, "svc"):
            u.svc.close()


def pick(mode, depth, turn, rng):
    free = [r for r, d in enumerate(depth) if d < int(mode[-1])]
    if not free:
        return None, []
    if mode == "p2c4":
        free = rng.sample(free, min(2, len(free)))
    return min(
        free, key=lambda r: (0 if mode == "rr4" else depth[r], (r - turn) % 8)
    ), free


def run():
    smoke = "--smoke" in sys.argv
    log = open("smoke.jsonl" if smoke else "events.jsonl", "x", buffering=1)

    def emit(event, **kw):
        log.write(json.dumps(dict(event=event, time=T(), **kw)) + "\n")

    ctx = mp.get_context("spawn")
    state = ctx.RawArray("q", [-1, 0, 0, 0] * 8)
    lock = ctx.Lock()
    qs = [ctx.Queue() for _ in range(8)]
    out = ctx.Queue()
    ps = [
        ctx.Process(
            target=worker, args=(r, qs[r], out, state, lock, smoke), daemon=True
        )
        for r in range(8)
    ]
    try:
        for p in ps:
            p.start()
        got = set()
        for _ in ps:
            msg = out.get(timeout=240)
            assert msg[0] == "ready", msg
            emit("ready", data=msg)
            got.add(msg[1])
        assert len(got) == 8

        def wave(rep, load, mode, count):
            name = f"{rep}-{load}-{mode}"
            rng = random.Random(841 + rep)
            turn = 0
            live = [[] for _ in ps]
            sent = done = 0
            origin = T() + 10000000
            gap = 300000 if smoke else 210000000
            offers = [
                origin + (i if load == "steady" else i // 16 * 16) * gap
                for i in range(count)
            ]
            emit("start", name=name, offers=offers, utc=time.time_ns())
            while done < count:
                now = T()
                if now > origin + 100 * 10**9:
                    raise TimeoutError(name)
                depth = list(map(len, live))
                can = sent < count and sum(depth) < 16 and min(depth) < int(mode[-1])
                timeout = min(0.5, max(0, (offers[sent] - now) / 1e9)) if can else 0.5
                try:
                    msg = out.get(timeout=timeout) if timeout else out.get_nowait()
                except queue.Empty:
                    if not can or T() < offers[sent]:
                        continue
                    begin = T()
                    with lock:
                        states = list(state)
                        snap = T()
                        r, candidates = pick(mode, depth, turn, rng)
                        turn = (r + 1) % 8
                        seed = 83000 + rep * 1000 + sent
                        live[r].append(sent)
                        grant = T()
                    qs[r].put((name, sent, seed))
                    emit(
                        "decision",
                        name=name,
                        i=sent,
                        seed=seed,
                        begin=begin,
                        snap=snap,
                        state=states,
                        depth=depth,
                        candidates=candidates,
                        r=r,
                        grant=grant,
                        send=T(),
                    )
                    sent += 1
                else:
                    receipt = T()
                    assert msg[0] == "done" and msg[1] == name, msg
                    _, _, i, r, marks, sha, codes, size, returned = msg
                    assert live[r].pop(0) == i
                    emit(
                        "done",
                        name=name,
                        i=i,
                        r=r,
                        marks=marks,
                        sha=sha,
                        codes=codes,
                        size=size,
                        returned=returned,
                        receipt=receipt,
                    )
                    done += 1
            emit("end", name=name)
            print("complete", name, done, round((T() - origin) / 1e9, 4), flush=True)

        wave(5, "warm", "rr4", 8)
        modes = ["p2c4", "jsq2", "rr4", "jsq1", "jsq4"]
        for rep in range(2):
            for load in ["steady", "burst"] if not rep else ["burst", "steady"]:
                for m in modes if (rep == 0) == (load == "steady") else modes[::-1]:
                    wave(rep, load, m, 64)
        emit("finished")
    finally:
        for q in qs:
            q.put(None)
        for p in ps:
            if p.pid:
                p.join(3)
        log.close()


if __name__ == "__main__":
    run()
