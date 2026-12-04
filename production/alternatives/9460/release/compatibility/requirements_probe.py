"""Read relevant Requires-Dist fields from the actual distributions, without imports."""
from importlib.metadata import distribution
from hashlib import sha256
import json
from packaging.requirements import Requirement

result={}
for name in ("ray","vllm","vllm-ascend","fastapi","starlette","pydantic"):
    dist=distribution(name)
    records=dist.requires or []
    result[name]=dict(version=dist.version,directory=str(dist._path),metadata_sha256=sha256(dist.read_text("METADATA").encode()).hexdigest(),
                      web_requirements=[s for s in records if Requirement(s).name.lower() in ("fastapi","starlette")])
print(json.dumps(result,indent=2))
