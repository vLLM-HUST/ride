"""Ray Jobs driver for the reserved 9455 compatibility environment. Called with FROZEN globals."""
import base64
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import zipfile


def run_member(node, role, run, token, manifest, embedded, member):
    from importlib import metadata
    from pathlib import Path, PurePosixPath
    import ray
    root=Path(manifest["shared"])
    scope=root/"production"/run
    uuid=subprocess.check_output(["nvidia-smi","--query-gpu=uuid","--format=csv,noheader"],text=True).splitlines()
    if ray.util.get_node_ip_address()!=node or uuid!=[manifest["nodes"][node]]:
        raise RuntimeError("Reserved node or visible physical GPU changed")
    if metadata.version("vllm")!=manifest["vllm"]:
        raise RuntimeError("Platform vLLM package differs from the release profile")
    import importlib.util
    verifier=scope/"qualification/production/operations/model_identity.py"
    if hashlib.sha256(verifier.read_bytes()).hexdigest()!=manifest["check_files"]["production/operations/model_identity.py"]:
        raise ValueError("Model verifier source changed")
    spec=importlib.util.spec_from_file_location("model_identity",verifier)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    for name, model in manifest["models"].items():
        if module.inventory(model["directory"])["sha256"]!=model["tree_sha256"]:
            raise ValueError("Frozen model weights or tokenizer changed: "+name)
        if hashlib.sha256((Path(model["directory"])/"config.json").read_bytes()).hexdigest()!=model["config_sha256"]:
            raise ValueError("Changed model configuration: "+name)
    with tempfile.TemporaryDirectory(prefix="ride-production-") as temp:
        tmp=Path(temp)
        lib=tmp/"site"
        addon=tmp/"addon-site"
        (tmp/"run-binding").write_text(run)
        for name,expected in sorted(manifest["wheels"].items()):
            if Path(name).name!=name:raise ValueError("Invalid wheel artifact name")
            if name in embedded:
                wheel=tmp/name
                wheel.write_bytes(base64.b64decode(embedded[name],validate=True))
            else:
                wheel=root/name
            with wheel.open("rb") as stream:
                total=hashlib.file_digest(stream,"sha256").hexdigest()
            if total!=expected:
                raise ValueError("Changed worker wheel: "+name)
            target=addon if name.startswith("ride_readiness_history_mod-") else lib
            with zipfile.ZipFile(wheel) as z:
                for entry in z.infolist():
                    p=PurePosixPath(entry.filename)
                    if p.is_absolute() or ".." in p.parts:raise ValueError("Invalid archive")
                    dest=Path(z.extract(entry,target))
                    if entry.external_attr >> 16 & 0o111:dest.chmod(dest.stat().st_mode|0o111)
        patch=(root/"ingress.py").read_bytes()
        if hashlib.sha256(patch).hexdigest()!=manifest["ingress_patch_sha256"]:
            raise RuntimeError("Unlimited business timeout patch digest mismatch")
        (lib/"ray/llm/_internal/serve/core/ingress/ingress.py").write_bytes(patch)
        (tmp/"member.py").write_text(member)
        (tmp/"manifest.json").write_text(json.dumps(manifest))
        env={k:v for k,v in os.environ.items() if not k.startswith("RAY_")}
        env.update(RAY_AUTH_MODE="token",RAY_AUTH_TOKEN=token,RAY_SERVE_LLM_ENABLE_DIRECT_STREAMING="0",
                   RAY_SERVE_LLM_ROUTER_HTTP_TIMEOUT="-1",RAY_SERVE_ENABLE_HA_PROXY="0",RAY_USAGE_STATS_ENABLED="0",
                   OMP_NUM_THREADS="1",TMPDIR=temp,PYTHONPATH=str(lib))
        if manifest["shape"]=="mixed":
            env.update(PYTHONPATH=os.pathsep.join((str(lib),str(addon))),PYTHONDONTWRITEBYTECODE="1",
                       RIDE_ADDON_SITE=str(addon))
        env.update(manifest["routing_env"])
        subprocess.run([sys.executable,"-u",str(tmp/"member.py"),role,str(scope),str(tmp/"manifest.json")],env=env,check=True)


def launch(manifest, embedded, member, checks, run):
    import fcntl
    import ray
    import secrets
    from ray.util.placement_group import placement_group, remove_placement_group
    from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy
    if ray.__version__!=manifest["outer_ray"]:raise ValueError("Platform Ray changed")
    ray.init(address="auto")
    nodes=[manifest["head"],*sorted(set(manifest["nodes"])-{manifest["head"]})]
    observed={n["NodeManagerAddress"] for n in ray.nodes() if n["Alive"] and n["Resources"].get("GPU")==1}
    if set(nodes)!=observed:raise RuntimeError("Dedicated workspace inventory changed")
    root=Path(manifest["shared"])/"production"
    root.mkdir(exist_ok=True,mode=0o700)
    if root.is_symlink() or root.stat().st_uid!=os.getuid() or root.stat().st_mode & 0o077:
        raise PermissionError("Production runtime requires an owned private directory")
    scope=root/run
    with (root/"owner.lock").open("a") as handle:
        fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if not __import__("re").fullmatch("campaign-[a-f0-9]{32}",manifest["campaign"]):
            raise ValueError("Invalid private evidence directory")
        campaign=root/manifest["campaign"]
        campaign.mkdir(mode=0o700,exist_ok=True)
        if campaign.is_symlink() or campaign.stat().st_uid!=os.getuid() or campaign.stat().st_mode&0o077:
            raise ValueError("Unexpected evidence directory owner")
        scope.mkdir(mode=0o700)
        for name,text in checks.items():
            path=Path(name)
            if path.is_absolute() or ".." in path.parts or hashlib.sha256(text.encode()).hexdigest()!=manifest["check_files"][name]:
                raise ValueError("Unexpected qualification source file")
            out=scope/"qualification"/path
            out.parent.mkdir(mode=0o700,exist_ok=True,parents=True)
            out.write_text(text)
        (scope/"checks").mkdir(mode=0o700)
        (scope/"results").mkdir(mode=0o700)
        pg=placement_group([{"CPU":4,"GPU":1,"node:"+n:0.001} for n in nodes],strategy="STRICT_SPREAD")
        running=[]
        try:
            ray.get(pg.ready(),timeout=180)
            auth=secrets.token_hex(32)
            task=ray.remote(num_cpus=4,num_gpus=1,max_retries=0)(run_member)
            for i,node in enumerate(nodes):
                strategy=PlacementGroupSchedulingStrategy(placement_group=pg,placement_group_bundle_index=i)
                running.append(task.options(scheduling_strategy=strategy).remote(node,"head" if i==0 else "worker",
                             run,auth,manifest,embedded,member))
            ray.get(running)
        finally:
            (scope/"finished").touch()
            if running:ray.wait(running,num_returns=len(running),timeout=120)
            remove_placement_group(pg)
