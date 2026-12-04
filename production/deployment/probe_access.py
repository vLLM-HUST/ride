"""Read the current 9455 version on approved transport paths without changing the workspace."""
import concurrent.futures
import datetime
import json
import subprocess
from pathlib import Path

target = "http://10.72.0.169:8265/api/version"
checks = {
    "strict_direct": ["ssh","-S","none","-o","ProxyCommand=/usr/bin/nc -b en0 -G 6 -w 12 %h %p","-o","HostName=222.20.95.34","-p","50032","-o","BatchMode=yes","-o","StrictHostKeyChecking=yes","-o","UpdateHostKeys=no","-o","ConnectTimeout=9","campus-50032","curl --noproxy '*' --max-time 6 -fsS "+target],
    "configured_jump": ["ssh","-S","none","-o","BatchMode=yes","-o","StrictHostKeyChecking=yes","-o","ConnectTimeout=8","campus-50032","curl --noproxy '*' --max-time 6 -fsS "+target],
    "coder_9455": ["curl","--noproxy","*","--max-time","10","-sS","-w","\nHTTP %{http_code}","https://coder-9455.sage.org.ai/api/v2/buildinfo"],
    "direct_dashboard": ["curl","--noproxy","*","--max-time","6","-fsS",target],
}
def check(item):
    key, argv = item
    try:
        proc = subprocess.run(argv,capture_output=True,text=True,timeout=22)
        result={"exit":proc.returncode,"stdout":proc.stdout[:300],"stderr":proc.stderr[:300]}
    except subprocess.TimeoutExpired:
        result={"exit":124,"stderr":"22 s local transport deadline"}
    return key,dict(command=argv, **result)
if __name__ == "__main__":
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        results=dict(pool.map(check,checks.items()))
    data={"at":datetime.datetime.now(datetime.timezone.utc).isoformat(),"checks":results}
    print(json.dumps(data,indent=2))
