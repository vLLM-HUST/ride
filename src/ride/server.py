"""Management HTTP API shared by CLI and workspace UI."""
import hmac
import json
import os
import stat
from pathlib import Path
from http.server import BaseHTTPRequestHandler
from urllib.parse import urlsplit, unquote

def management_credential(config):
    """Read one owner-only operator credential at startup."""
    enabled = config.get("production_writes", False)
    if type(enabled) is not bool:
        raise ValueError("production_writes must be a boolean")
    if not enabled:
        if "management_token_file" in config:
            raise ValueError("management_token_file requires production_writes")
        return None
    path = config.get("management_token_file")
    if not path or not Path(path).is_absolute():
        raise ValueError("Absolute management_token_file required")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        meta = os.fstat(fd)
        if not stat.S_ISREG(meta.st_mode) or meta.st_uid != os.geteuid() or meta.st_mode & 0o077 or meta.st_size > 514:
            raise ValueError("Expected owner-only credential file")
        key = stream.read(514).strip()
    if not 32 <= len(key) <= 512 or any(c < 33 or c > 126 for c in key):
        raise ValueError("Invalid management credential")
    return b"Bearer " + key


def handler(config, runtime=None):
    settings = {**config, **getattr(runtime, "config", {})}
    writer = management_credential(settings)
    class Handler(BaseHTTPRequestHandler):
        def reply(self, value, status=200):
            body=json.dumps(value).encode();self.send_response(status)
            self.send_header('Content-Type','application/json');self.send_header('Cache-Control','no-store')
            self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
        def parts(self): return [unquote(p) for p in urlsplit(self.path).path.strip('/').split('/')]
        def do_GET(self):
            parts=self.parts()
            try:
                if parts==['healthz']: return self.reply({'status':'ok','service':'ride'})
                if runtime and parts==['api','v1','capabilities']:return self.reply(runtime.capabilities())
                if parts==['api','v1','status']: return self.reply(runtime.snapshot() if runtime else {'controllers':[],'model_services':[],'operations':[],'capabilities':{'mutate':False}})
                if runtime and parts[:2]==['api','v1'] and len(parts)>=3:
                    kind=parts[2].replace('-','_')
                    if kind in ('controllers','model_services'):
                        if len(parts)==3: return self.reply(runtime.snapshot()[kind])
                        if len(parts)==4: return self.reply(runtime.describe(kind,parts[3]))
                        if len(parts)==5 and parts[4]=='logs': return self.reply(runtime.logs(kind,parts[3]))
                if runtime and len(parts)==4 and parts[:3]==['api','v1','operations']:
                    return self.reply(runtime.describe_operation(parts[3]))
                if parts in ([''],['index.html']):
                    body=Path(__file__).with_name('index.html').read_bytes();self.send_response(200)
                    self.send_header('Content-Type','text/html; charset=utf-8');self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body);return
                self.send_error(404)
            except ValueError as e:self.reply({'error':str(e)},404)
            except Exception as e:self.reply({'error':type(e).__name__},503)
        def do_POST(self):
            if not runtime:self.send_error(405);return
            if writer is not None:
                values = self.headers.get_all("Authorization") or []
                if len(values) != 1 or not hmac.compare_digest(values[0].encode(), writer):
                    self.reply({"error": "Operator credential required"}, 403)
                    return
            if self.headers.get('Content-Type')!='application/json':self.send_error(403);return
            origin=self.headers.get('Origin')
            if origin and urlsplit(origin).netloc!=self.headers.get('Host'):self.send_error(403);return
            parts=self.parts()
            if len(parts)!=5 or parts[:2]!=['api','v1'] or parts[2] not in ('controllers','model-services') or parts[4] not in ('start','stop'):
                self.send_error(404);return
            try:
                length=int(self.headers.get('Content-Length','0'))
                if not 0<=length<=65536:raise ValueError('Request body too large')
                changes=json.loads(self.rfile.read(length) or b'{}')
                if not isinstance(changes,dict):raise ValueError('Configuration must be an object')
                kind=parts[2].replace('-','_');name=parts[3]
                if writer is not None:
                    required = {"expected_job_id"} if parts[4] == "stop" else {"spec", "operation_id", "expected_job_id"}
                    if set(changes) != required:
                        raise ValueError("Production mutations require explicit lifecycle preconditions")
                    if parts[4] == "stop" and not (isinstance(changes["expected_job_id"], str) and changes["expected_job_id"]):
                        raise ValueError("Exact Job identity required")
                if parts[4]=='start':
                    # Old predeclared Controller endpoint stays compatible.
                    if set(changes)&{'spec','operation_id','expected_job_id'}:
                        if set(changes)!={'spec','operation_id','expected_job_id'} or not isinstance(changes['spec'],dict):
                            raise ValueError('Conditional start requires spec, operation_id and expected_job_id')
                        result=runtime.start_instance(kind,name,changes['spec'],operation_id=changes['operation_id'],expected_job_id=changes['expected_job_id'])
                    elif not changes and kind=='controllers':result=runtime.start(name)
                    else:result=runtime.start_instance(kind,name,changes or None)
                else:
                    if set(changes)-{'expected_job_id'}:raise ValueError('Unsupported stop condition')
                    if changes:result=runtime.stop_instance(kind,name,expected_job_id=changes['expected_job_id'])
                    else:result=runtime.stop_instance(kind,name)
                self.reply(result,202)
            except (ValueError,KeyError) as e:self.reply({'error':str(e)},409)
            except Exception as e:self.reply({'error':type(e).__name__},503)
    return Handler
