#!/usr/bin/env bash
# Run inside the dedicated, newly allocated Ray head after staging the release payload.
set -euo pipefail
umask 077
root=/workspace/home/ride-production-260
art="$root/artifacts"
exec 9>"$root/preparation.lock"
flock -n 9
case "$(hostname)" in ray-admin-myc-ride-prod-260-head-*) ;; *) exit 17;; esac
if [ -e "$root/active.json" ]; then
  echo 'Use a separately reviewed maintenance generation for a previously deployed workspace.' >&2
  exit 2
fi
python3 -m venv --system-site-packages "$root/venv"
mkdir -p "$root/source" "$root/compat"
cp "$art"/compat/{ray_serve_compat023.py,sitecustomize.py,requirements.txt} "$root/source/"
cp "$root/source/sitecustomize.py" "$root/compat/"
"$root/venv/bin/python" - <<'PY'
import hashlib, json, pathlib
root=pathlib.Path("/workspace/home/ride-production-260")
versions=json.loads((root/"artifacts/package-inventory.json").read_text())
(root/"constraints.txt").write_text("".join(f"{name}=={version}\n" for name,version in sorted(versions.items())))
for name,h in json.loads((root/"artifacts/sources.json").read_text())["hashes"].items():
    if hashlib.sha256((root/"source"/name).read_bytes()).hexdigest()!=h: raise ValueError("Compatibility code drift")
PY
mkdir -p "$root/wheelhouse"
"$root/venv/bin/python" -m pip --disable-pip-version-check download --only-binary=:all: --no-deps --index-url https://pypi.tuna.tsinghua.edu.cn/simple --dest "$root/wheelhouse" ray==2.60.0
"$root/venv/bin/python" - <<'PYHASH'
import pathlib,json,hashlib
root=pathlib.Path("/workspace/home/ride-production-260")
wheel=root/"wheelhouse/ray-2.60.0-cp312-cp312-manylinux2014_aarch64.whl"
with wheel.open("rb") as f: checksum=hashlib.file_digest(f,"sha256").hexdigest()
if checksum!=json.loads((root/"artifacts/sources.json").read_text())["wheel_sha256"]:raise ValueError("Ray wheel digest changed")
PYHASH
"$root/venv/bin/python" -m pip --disable-pip-version-check install --index-url https://pypi.tuna.tsinghua.edu.cn/simple -c "$root/constraints.txt" -r "$root/source/requirements.txt" "$root/wheelhouse/ray-2.60.0-cp312-cp312-manylinux2014_aarch64.whl"
"$root/venv/bin/python" - <<'PY'
import hashlib,pathlib,sysconfig,urllib.request,json
root=pathlib.Path("/workspace/home/ride-production-260")
p=pathlib.Path(sysconfig.get_path("purelib"))
if root not in p.resolve().parents:raise ValueError("Refusing to change the platform Python")
(p/"ride9460-compat.pth").write_text(str(root/"source")+"\n"+str(root/"compat")+"\n")
PY
exec bash "$art/start.sh"
