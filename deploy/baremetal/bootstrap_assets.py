"""Prepare release inputs on the head. Private registries may use prepopulated assets."""
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

from baremetal import HERE, read, write
from models import fetch as snapshot
from prefetch_oci import pull
from prepare_overlay import fetch as wheel


def sha(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda:f.read(4<<20),b""):h.update(block)
    return h.hexdigest()


def tools(cache):
    suffix=Path("tools/deb")
    cache.joinpath(suffix).mkdir(parents=True,exist_ok=True)
    packages={"umoci":"local","squashfuse":"fuse","libsquashfuse0":"fuse","libfuse2":"fuse","squashfs-tools":"local"}
    for pkg,group in packages.items():
        archives=sorted((cache/suffix).glob(pkg+"_*.deb"))
        if not archives:
            subprocess.run(["apt-get","download",pkg],cwd=cache/suffix,check=True)
            archives=sorted((cache/suffix).glob(pkg+"_*.deb"))
        deb,=archives
        subprocess.run(["dpkg-deb","-x",str(deb),str(cache/"tools"/group)],check=True)


def prepare(cfg,cache,model_asset):
    cache.mkdir(parents=True,exist_ok=True)
    lock_path=HERE/"nvidia-overlay.lock.json"
    if cfg.get("lock") != lock_path.name or cfg.get("lock_sha256") != sha(lock_path):
        raise ValueError("Native runtime dependency lock differs from inventory")
    lock=read(lock_path)
    folder=cache/"overlay";folder.mkdir(exist_ok=True)
    for name,expected in lock.items():
        dest=folder/name
        if dest.exists() and sha(dest)==expected:continue
        bundled=[HERE/"wheels"/name,HERE.parents[1]/"production/wheels"/name]
        for source in bundled:
            if source.is_file() and sha(source)==expected:
                shutil.copyfile(source,dest);break
        else:wheel((name,expected,folder))
    write(folder/"manifest.json",lock)
    fs=cache/"engine.sqfs"
    if not (fs.is_file() and (cache/"engine.sha256").exists() and (cache/"tools/fuse/usr/bin/squashfuse").exists()):
        tools(cache)
        image=cfg["image"]
        pull(image["repository"],image["manifest_sha256"],cache/"image",cfg.get("digest_pinned_private_registry",False))
        bundle=cache/"engine-bundle"
        if not (bundle/"umoci.json").exists():
            subprocess.run([cache/"tools/local/usr/bin/umoci","unpack","--rootless","--image",str(cache/"image")+":engine",bundle],check=True)
        partial=cache/"engine.sqfs.partial"
        subprocess.run([cache/"tools/local/usr/bin/mksquashfs",bundle/"rootfs",partial,"-comp","lz4","-noappend","-processors","4","-no-xattrs"],check=True)
        partial.replace(fs)
        (cache/"engine.sha256").write_text(sha(fs)+"  engine.sqfs\n")
    model=cfg["model"]
    dest=cache/model_asset
    if not (dest/"snapshot.json").exists():
        from contextlib import redirect_stdout
        import io
        receipt=io.StringIO()
        with redirect_stdout(receipt):snapshot(model["repo"],model["revision"],dest)
        write(dest/"snapshot.json",json.loads(receipt.getvalue()))
