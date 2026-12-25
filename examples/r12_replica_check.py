"""IPC-only admission rehearsal for two replicas. No model inference or speedup."""
import json
from multiprocessing import get_context
from pathlib import Path
from ride.route_guard import Inflight


def check(ok):
    if not ok:
        raise ValueError("Replica admission or completion invariant failed")


def replica(pipe):
    active = set()
    while True:
        op, key = pipe.recv()
        if op == "accept":
            check(key not in active)
            active.add(key)
        elif op == "finish":
            active.remove(key)
        else:
            check(op == "stop" and not active)
        pipe.send((op, key, len(active)))
        if op == "stop":
            return


def rehearse(rows, drain=False):
    """Rows contain a unique ID, arrival, finish and prompt token count.

    Use original event order, never the output length or future finish time in
    the routing decision. Simulate stopping admissions to B after 50 starts.
    Resume after its in-flight set drains and at least 100 starts have occurred.
    """
    check(len(rows) == len({x[0] for x in rows}) == 200)
    check(all(start < end and type(size) is int and size > 0
              for _, start, end, size in rows))
    events = sorted((t, op, key, n) for key, a, b, n in rows
                    for t, op in ((a, 1), (b, 0)))
    ctx = get_context("spawn")
    pipes, children = {}, []
    active, completed = {}, set()
    guard = Inflight()
    counts, accepted = [0, 0], [0, 0]
    restored = overrides = peak = 0
    paused = False

    def send(index, action, key):
        pipe = pipes[index]
        pipe.send((action, key))
        check(pipe.poll(10) and pipe.recv() == (action, key, counts[index]))

    try:
        for i in range(2):
            reader, writer = ctx.Pipe()
            process = ctx.Process(target=replica, args=(writer,))
            process.start()
            writer.close()
            children.append(process)
            pipes[i] = reader
        for _, op, key, size in events:
            if op:
                seen = sum(accepted)
                if drain and seen == 50:
                    paused = True
                if paused and not counts[1] and seen >= 100:
                    guard.forget(1)
                    restored = seen
                    paused = False
                check(key not in completed and key not in active and len(active) < 16)
                if paused:
                    i = 0
                else:
                    chosen = guard.lighter(0, 1, *counts)
                    overrides += chosen is not None
                    i = chosen if chosen is not None else int(counts[0] > counts[1])
                active[key] = i
                guard.accept(i, key, size)
                counts[i] += 1
                accepted[i] += 1
                send(i, "accept", key)
            else:
                i = active.pop(key)
                counts[i] -= 1
                guard.finish(i, key)
                send(i, "finish", key)
                completed.add(key)
            check(len(active) == guard.total == sum(counts))
            peak = max(peak, len(active))
        check(not active and len(completed) == 200 and min(accepted) > 0)
        check(not drain or (restored and restored < 200))
        for i, child in enumerate(children):
            send(i, "stop", None)
            child.join(10)
            check(child.exitcode == 0)
        return dict(accepted=accepted, completed=len(completed), peak=peak,
                    guard_choices=overrides, resumed_after=restored or None,
                    inference=False, throughput=None)
    finally:
        for child in children:
            if child.is_alive():
                child.terminate()
                child.join()
        for pipe in pipes.values():
            pipe.close()


if __name__ == "__main__":
    import sys
    rows = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    print(json.dumps(dict(steady=rehearse(rows), drain=rehearse(rows, True))))
