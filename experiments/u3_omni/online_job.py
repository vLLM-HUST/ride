"""Submit one online concurrency sweep on an explicitly assigned Ray node."""
import os
from pathlib import Path
import subprocess
import sys

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy


@ray.remote(num_cpus=1, resources={"NPU": 1}, max_retries=0)
def measure(mode, batch, root, output):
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
    subprocess.run(["npu-smi", "info"], check=True)
    subprocess.run([str(python), "-u", f"{root}/experiment/online.py", mode, batch, output],
                   check=True, env=env, cwd=root, timeout=1200)
    subprocess.run(["npu-smi", "info"], check=True)


if __name__ == "__main__":
    ip, root, mode, batch, output = sys.argv[1:]
    ray.init(address="auto")
    node, = [n for n in ray.nodes() if n["Alive"] and n["NodeManagerAddress"] == ip]
    if node["Resources"].get("NPU") != 1 or not all(Path(p).is_absolute() for p in (root, output)):
        raise ValueError("Expected one NPU and absolute paths")
    strategy = NodeAffinitySchedulingStrategy(node_id=node["NodeID"], soft=False)
    ray.get(measure.options(scheduling_strategy=strategy).remote(mode, batch, root, output))
