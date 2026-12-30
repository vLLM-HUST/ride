"""Run once per engine, in separate processes on the same isolated NPU."""
import argparse
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
from time import perf_counter
import zlib
from contextlib import contextmanager

from ride_u3_omni import MODEL_DIR, generate, load_service, register

PROMPTS = (
    "A red apple on a white table.",
    "A small blue boat on a lake at sunset.",
    "A blue ceramic teapot on a wooden table.",
    "A yellow bicycle against a brick wall.",
)


@contextmanager
def backend(engine):
    if engine == "native":
        service = load_service()
        try:
            yield lambda text, size: generate(service, text, size)
        finally:
            service.close()
        return

    from vllm_omni.entrypoints.omni import Omni
    from vllm_omni.inputs.data import OmniDiffusionSamplingParams

    register()
    model = Omni(model=MODEL_DIR, model_class_name="RideU3Pipeline", enforce_eager=True,
                 max_num_seqs=1)

    def run(text, size):
        params = OmniDiffusionSamplingParams(height=size, width=size, seed=42,
                                             num_inference_steps=8, num_outputs_per_prompt=1)
        result, = model.generate([{"prompt": text}], sampling_params_list=[params], use_tqdm=False)
        if not result.finished:
            raise RuntimeError("Unfinished Omni generation")
        image, = result.images
        return image

    try:
        yield run
    finally:
        model.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("engine", choices=["native", "omni"])
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    args.output.mkdir(parents=True, exist_ok=False)
    packages = {k: version(k) for k in ("torch", "torch-npu", "transformers", "vllm",
                                         "vllm-ascend", "vllm-omni", "ride-u3-omni")}
    if packages["vllm-omni"] != "0.23.0rc1":
        raise RuntimeError("Unexpected Omni version")
    start = perf_counter()
    with backend(args.engine) as run, (args.output / "samples.jsonl").open("x") as out:
        init = perf_counter() - start
        for size in (512, 1024):
            for iteration in range(-1, 3):
                for i, prompt in enumerate(PROMPTS):
                    if iteration == -1 and i > 0:
                        continue
                    t = perf_counter()
                    image = run(prompt, size)
                    seconds = perf_counter() - t
                    rgb = image.convert("RGB")
                    if rgb.size != (size, size) or not any(a < b for a, b in rgb.getextrema()):
                        raise RuntimeError("Invalid image output")
                    name = f"{size}-{iteration}-{i}.png"
                    # PNG encoding is outside the measured generation time.
                    if size == 512:
                        rgb.save(args.output / name, compress_level=1, compress_type=zlib.Z_RLE)
                    else:
                        rgb.save(args.output / name)
                    row = dict(engine=args.engine, packages=packages, init_seconds=init,
                               size=size, iteration=iteration, index=i, prompt=prompt, seed=42,
                               steps=8, seconds=seconds, file=name,
                               rgb_sha256=hashlib.sha256(rgb.tobytes()).hexdigest())
                    print(json.dumps(row), file=out, flush=True)
                    print(name, round(seconds, 4), row["rgb_sha256"], flush=True)
    (args.output / "complete").touch(exist_ok=False)


if __name__ == "__main__":
    main()
