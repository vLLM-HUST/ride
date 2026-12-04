"""Use the original allowlisted evidence retrieval against the current workspace transport."""
from pathlib import Path
import sys
from access import prior,api
import jobs
jobs.api=api
jobs.folder=Path(__file__).resolve().parent
if sys.argv[1] not in {"mb0-framework-"+h for h in ("tm1","tm2","tm4")}:
    raise ValueError("Unrecognized MB0 run")
source=(prior/"collect.py").read_text()
exec(compile(source,str(prior/"collect.py"),"exec"),{"__name__":"__main__"})
