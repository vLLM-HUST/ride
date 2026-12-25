"""Run as one Ray Job on a dedicated, prepared two-Pod Ray cluster."""
import os
from pathlib import Path
import subprocess
import sys

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy


@ray.remote(num_cpus=1, resources={"NPU": 1}, max_retries=0)
def measure(role, root, output):
    assigned = ray.get_runtime_context().get_accelerator_ids()["NPU"]
    if len(assigned) != 1 or assigned != [os.environ["ASCEND_RT_VISIBLE_DEVICES"]]:
        raise RuntimeError("Expected exactly one assigned NPU")
    python = Path(root) / "env/bin/python"
    env = os.environ.copy()
    # Keep CANN compiler modules (tbe) visible in spawned diffusion workers.
    cann = [p for p in env.get("PYTHONPATH", "").split(os.pathsep)
            if p.startswith("/usr/local/Ascend/") and Path(p).is_dir()]
    if not any((Path(p) / "tbe").is_dir() for p in cann):
        raise RuntimeError("CANN Python packages missing from the Ray environment")
    env["PYTHONPATH"] = os.pathsep.join(cann)
    # Match Lumina dev4. Scope the allocator to the two benchmark subprocesses.
    allocator = Path("/lib/aarch64-linux-gnu/libjemalloc.so.2")
    if not allocator.is_file():
        raise RuntimeError("Expected the image's ARM64 jemalloc runtime")
    env.update(LD_PRELOAD=str(allocator), OMP_NUM_THREADS="2", OPENBLAS_NUM_THREADS="1", TOKENIZERS_PARALLELISM="false",
               HOME=f"{root}/home", HF_HUB_OFFLINE="1", TRANSFORMERS_OFFLINE="1",
               PATH=f"{root}/env/bin:" + env["PATH"], RIDE_U3_ROOT=f"{root}/src",
               RIDE_U3_WEIGHTS=f"{root}/weights",
               VLLM_PLUGINS="ascend,vllm_omni_register_models,ride_u3_omni")
    folder = Path(output) / role
    folder.mkdir(exist_ok=False)
    order = ("native", "omni") if role == "head" else ("omni", "native")
    for engine in order:
        print(role, engine, "starting", flush=True)
        subprocess.run(["npu-smi", "info"], check=True)
        subprocess.run([str(python), "-u", f"{root}/experiment/benchmark.py", engine,
                        str(folder / engine)], check=True, env=env, cwd=root, timeout=1500)
        subprocess.run(["npu-smi", "info"], check=True)
    return role


def main(root, output, head_ip, worker_ip):
    if not all(Path(p).is_absolute() for p in (root, output)):
        raise ValueError("Both paths must be absolute")
    ray.init(address="auto")
    nodes = {n["NodeManagerAddress"]: n for n in ray.nodes() if n["Alive"]}
    if (head_ip == worker_ip or set(nodes) != {head_ip, worker_ip}
            or any(n["Resources"].get("NPU") != 1 for n in nodes.values())):
        raise RuntimeError("Unexpected cluster membership or resources")
    Path(output).mkdir(exist_ok=False)
    jobs = []
    for role, ip in (("head", head_ip), ("worker", worker_ip)):
        strategy = NodeAffinitySchedulingStrategy(node_id=nodes[ip]["NodeID"], soft=False)
        jobs.append(measure.options(scheduling_strategy=strategy).remote(role, root, output))
    ray.wait(jobs, num_returns=2)
    print(ray.get(jobs))
    subprocess.run([f"{root}/env/bin/python", f"{root}/experiment/compare.py", output], check=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
