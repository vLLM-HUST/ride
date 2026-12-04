"""Exercise the image's real getenv patch against a disposable value, without a cluster token."""
import hashlib
import importlib.util
import io
import json
import logging
import os
from pathlib import Path
import sys
import uuid

probe="qualification-"+uuid.uuid4().hex
os.environ["RIDE_TEST_ENV_RECORD"]=probe
capture=io.StringIO()
logging.basicConfig(level=logging.INFO,stream=capture,format="%(name)s %(message)s",force=True)
before=list(logging.getLogger("torch_npu.env").filters)
actual=Path("/usr/local/python3.12.13/lib/python3.12/site-packages/torch_npu/utils/patch_getenv.py")
spec=importlib.util.spec_from_file_location("qualification_actual_npu_getenv",actual)
module=importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
if os.getenv("RIDE_TEST_ENV_RECORD")!=probe:raise ValueError("Environment read changed")
logging.getLogger("ride.test").info("other logger preserved")
log=capture.getvalue()
suppressed=probe not in log
if "other logger preserved" not in log:raise RuntimeError("Unrelated logging was affected")
print(json.dumps(dict(suppressed=suppressed,guard_count=len(before),source_sha256=hashlib.sha256(actual.read_bytes()).hexdigest(),
    unrelated_logger_active=True,python=sys.executable)))
if suppressed!=("--guarded" in sys.argv):raise SystemExit(2)
