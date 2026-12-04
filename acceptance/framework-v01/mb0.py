"""Repeat the frozen MB0 traces using the repaired RIDE wheel and previous native arms."""
import base64,hashlib,json,shlex,sys
from pathlib import Path
from access import api,submit,SESSION,prior
d=Path(__file__).resolve().parent
host=sys.argv[1]
if host not in ("tm1","tm2","tm4") or api("/api/version")["session_name"]!=SESSION:
    raise ValueError("Expected the frozen MB0 host and workspace")
run="mb0-framework-"+host
original="mb0-formal-"+host
source=(prior/(original+".py")).read_text()
a=source.index("    wheels =");b=source.index("    print",a)
frozen=json.loads((prior/"wheel-lock.json").read_text())
frozen={k:v for k,v in frozen.items() if not k.startswith("ride_control_plane-")}
source=source[:a]+f"    lock={frozen!r}\n    wheels=[source/n for n in lock]\n    assert all(hashlib.file_digest(p.open('rb'),'sha256').hexdigest()==lock[p.name] for p in wheels)\n"+source[b:]
wheel,=(d/"wheels").glob("ride_control_plane*.whl")
encoded=base64.b64encode(wheel.read_bytes()).decode()
source=source.replace("        for wheel in wheels:",f"        import base64\n        patched=Path(folder)/{wheel.name!r}\n        patched.write_bytes(base64.b64decode({encoded!r}))\n        wheels.append(patched)\n        for wheel in wheels:")
source=source.replace(repr(original)+"))",repr(run)+"))")
assert repr(run)+"))" in source
print(submit("ride-v01-"+run,source))
