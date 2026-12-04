"""Verify rc4 fail-closed semantics at the Python stream boundary using the released wheel."""
import asyncio
import json
from importlib.metadata import version

from audit_rc3_cancel import probe
from ride_serve_kv.quiescence import GenerationGate


async def reset_result(gate):
    try:
        async with gate.reset():
            return "allowed"
    except RuntimeError as error:
        return str(error)


async def complete(gate):
    async def stream():
        yield "token"
    async def open_stream():
        return stream()
    return [item async for item in gate.track(open_stream, True)]


async def qualify(failure):
    gate = GenerationGate()
    async def stream():
        yield "token"
        if failure == "stream_failure":
            raise OSError("deliberate CPU fixture exception")
    async def open_stream():
        if failure == "open_failure":
            raise OSError("deliberate CPU fixture exception")
        return stream()

    new = await reset_result(gate)
    wrapped = gate.track(open_stream, False)
    try:
        if failure == "early_close":
            assert await anext(wrapped) == "token"
            await wrapped.aclose()
        else:
            async for _ in wrapped:
                pass
    except OSError:
        assert failure in {"stream_failure", "open_failure"}
    after = await reset_result(gate)
    ordinary = await complete(gate)
    later = await reset_result(gate)
    new_object = await reset_result(GenerationGate())
    assert new == new_object == "allowed" and ordinary == [["token"]]
    assert (after == "allowed") == (failure == "none")
    assert later == after and gate.active == 0
    return dict(before=new, after=after, later=later, ordinary=ordinary,
                active=gate.active, fresh_gate=new_object)


async def run():
    assert version("ride-serve-kv-mod") == "0.1.2rc4"
    result = {case: await qualify(case) for case in ["none", "early_close", "stream_failure", "open_failure"]}
    for name, inside in [("close_then_cancel", False), ("pending_read_cancel_twice", True)]:
        row = await probe(inside)
        assert row["reset_allowed_during_unfinished_cleanup"] is False
        result[name] = row
    print(json.dumps(dict(scope="Installed rc4 Python stream guard plus synthetic stream. No hardware.",
                          distribution=version("ride-serve-kv-mod"), scenarios=result), indent=2))


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(run(), 5))
