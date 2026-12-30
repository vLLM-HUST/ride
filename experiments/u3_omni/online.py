"""Closed-loop requests against a resident native service or AsyncOmni."""
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
from time import perf_counter
import zlib

from ride_u3_omni import MODEL_DIR, generate, load_service, register

PROMPTS = tuple(f"A {color} car on a quiet street." for color in
                ("red", "green", "blue", "black", "white", "yellow", "pink", "brown"))


async def benchmark(args):
    path = args.output
    path.mkdir(parents=True, exist_ok=False)
    start = perf_counter()
    if args.mode == "native":
        pool = ThreadPoolExecutor(max_workers=1)
        service = pool.submit(load_service).result()

        async def submit(text, rid):
            return await asyncio.get_running_loop().run_in_executor(pool, generate, service, text, 512)

        def close():
            try:
                pool.submit(service.close).result()
            finally:
                pool.shutdown()
    else:
        from vllm_omni.entrypoints.async_omni import AsyncOmni
        from vllm_omni.inputs.data import OmniDiffusionSamplingParams

        register()
        engine = AsyncOmni(model=MODEL_DIR, model_class_name="RideU3Pipeline",
                           step_execution=args.mode == "step", enforce_eager=True,
                           max_num_seqs=args.batch, cache_backend="none")

        async def submit(text, rid):
            params = OmniDiffusionSamplingParams(height=512, width=512, seed=42,
                                                 num_inference_steps=8, num_outputs_per_prompt=1)
            images = []
            async for result in engine.generate(prompt={"prompt": text}, request_id=rid,
                                                sampling_params_list=[params]):
                if result.request_id != rid:
                    raise RuntimeError("Wrong client request ID")
                if result.finished:
                    images.extend(result.images)
            image, = images
            return image

        close = engine.shutdown
    print("INIT", args.mode, args.batch, perf_counter() - start, flush=True)
    try:
        with (path / "samples.jsonl").open("x") as out:
            for c in [0, 1, 2, 4, 8]:
                count = 1 if c == 0 else 8
                gate = asyncio.Event()
                counter = iter(range(count))
                samples = []

                async def client():
                    await gate.wait()
                    for index in counter:
                        rid = f"u3{args.mode}b{args.batch}c{c}i{index}"
                        before = perf_counter()
                        image = await submit(PROMPTS[index], rid)
                        samples.append((index, rid, before, perf_counter(), image))

                clients = [asyncio.create_task(client()) for _ in range(c or 1)]
                await asyncio.sleep(0)
                t0 = perf_counter()
                gate.set()
                await asyncio.gather(*clients)
                # No PNG saves or image hashing on the timed path.
                elapsed = max(r[3] for r in samples) - t0
                if sorted(r[0] for r in samples) != list(range(count)):
                    raise RuntimeError("Missing response")
                for index, rid, before, after, image in samples:
                    rgb = image.convert("RGB")
                    if rgb.size != (512, 512) or not any(a < b for a, b in rgb.getextrema()):
                        raise RuntimeError("Invalid output")
                    rgb.save(path / f"{rid}.png", compress_level=1, compress_type=zlib.Z_RLE)
                    row = dict(mode=args.mode, batch=args.batch, concurrency=c, request=rid,
                               prompt=PROMPTS[index], index=index, elapsed=elapsed,
                               start=before - t0, finish=after - t0, seconds=after - before,
                               sha256=hashlib.sha256(rgb.tobytes()).hexdigest())
                    print(json.dumps(row), file=out, flush=True)
                print("GROUP", args.mode, args.batch, c, count, elapsed, flush=True)
    finally:
        close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("native", "request", "step"))
    parser.add_argument("batch", type=int, choices=(1, 2, 4))
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.mode != "step" and args.batch != 1:
        parser.error("Only step mode supports multiple scheduled requests")
    os.umask(0o077)
    asyncio.run(benchmark(args))
