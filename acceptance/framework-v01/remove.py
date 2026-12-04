"""Signal graceful teardown only for a run whose submitted source was recorded locally."""
import ast,base64,hashlib,re,shlex,sys,time,zlib
from pathlib import Path
from access import api,submit,SESSION,ROOT
d=Path(__file__).resolve().parent
def remove(run):
    if not re.fullmatch("framework[a-z0-9]{2,16}",run) or api("/api/version")["session_name"]!=SESSION:
        raise ValueError("Invalid workspace or framework run")
    name="ride-v01-"+run
    job=api("/api/jobs/"+name)
    command=shlex.split(job["entrypoint"])[-1]
    blob=re.search(r"b64decode\(('.*?')\)",command)
    code=zlib.decompress(base64.b64decode(ast.literal_eval(blob[1])))
    if hashlib.sha256(code).hexdigest()!=(d/run/"submitted.sha256").read_text().strip():
        raise ValueError("Refusing mismatched job")
    if job["status"] in ("FAILED","STOPPED","SUCCEEDED"):return (name,job["status"])
    marker="ride-v01-remove-"+run+"-"+str(time.time_ns())
    submit(marker,f"from pathlib import Path; p=Path({ROOT!r})/{run!r}; p.mkdir(exist_ok=True); (p/'remove').touch()")
    return name,marker
if __name__=="__main__": print(remove(sys.argv[1]))
