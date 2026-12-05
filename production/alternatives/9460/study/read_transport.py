"""Retry only read-only/idempotent operator calls after a transport error, preserving validation failures."""
import json
import subprocess
import sys
import time


def lost(exc):
    if isinstance(exc,json.JSONDecodeError):
        return True
    if isinstance(exc,(ConnectionError,TimeoutError)):
        return True
    if not isinstance(exc,subprocess.CalledProcessError):
        return False
    raw=exc.stderr or b""
    msg=(raw.decode(errors="replace") if isinstance(raw,bytes) else raw).lower()
    return exc.returncode==255 or any(s in msg for s in ("unexpected eof","connection reset","connection closed",
                           "connection timed out","lost connection","closed by remote host","i/o timeout"))


def retry(fn,delay=15,attempts=120):
    for index in range(attempts):
        try:return fn()
        except (json.JSONDecodeError,subprocess.CalledProcessError,ConnectionError,TimeoutError) as exc:
            if not lost(exc) or index+1==attempts:raise
            print(json.dumps(dict(readback_error=type(exc).__name__,attempt=index+1,epoch=time.time())),file=sys.stderr,flush=True)
            time.sleep(delay)


def stream_to(call,command,destination):
    def read():
        destination.seek(0);destination.truncate()
        return call(command,stdout=destination,stderr=subprocess.PIPE)
    return retry(read)
