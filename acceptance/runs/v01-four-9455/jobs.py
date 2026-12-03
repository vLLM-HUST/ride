"""Submit and inspect only named jobs in the approved workspace."""
import base64, json, shlex, subprocess, sys, time, zlib
from pathlib import Path
folder=Path(__file__).resolve().parent
target="http://10.72.0.169:8265"
def api(path, data=None):
    args=["curl","--noproxy","*","-fsS","--max-time","20"]
    if data is not None: args+=["-H","Content-Type: application/json","--data-binary","@-"]
    command=shlex.join(args+[target+path])
    for attempt in range(3 if data is None else 1):
        out=subprocess.run(["ssh","-o","BatchMode=yes","-o","ConnectTimeout=10","campus-50032",command],
                           input=json.dumps(data) if data is not None else None,capture_output=True,text=True)
        if out.returncode==0:break
        if out.returncode!=255:break
        time.sleep(1)
    out.check_returncode()
    return json.loads(out.stdout)
if __name__=="__main__":
    action,name=sys.argv[1:3]
    if not name.startswith("ride-v01-"):raise ValueError(name)
    if action=="submit":
        assert api("/api/version")["session_name"]=="session_2026-12-03_17-51-15_681860_1"
        code=base64.b64encode(zlib.compress(Path(sys.argv[3]).read_bytes())).decode()
        script=f'import zlib,base64;exec(compile(zlib.decompress(base64.b64decode("{code}")),"{name}","exec"))'
        obj=api("/api/jobs/",{"submission_id":name,"entrypoint":shlex.join(["python3","-u","-c",script]),"entrypoint_num_cpus":0})
    elif action=="logs":
        obj=api("/api/jobs/"+name+"/logs")["logs"]
        (folder/(name+".log")).write_text(obj);print(obj[-4500:]);sys.exit()
    else:
        row=api("/api/jobs/"+name);obj={k:row.get(k) for k in ("submission_id","status","message","start_time","end_time")}
    print(json.dumps(obj));(folder/(name+"-"+action+".json")).write_text(json.dumps(obj,indent=2))
