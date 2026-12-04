import os
import sys
import contextlib
if os.environ.get('RAY_SERVE_VLLM023_COMPAT') == '1':
    with contextlib.redirect_stdout(sys.stderr):
        from ray_serve_compat023 import install
        install()
        print('COMPAT023_BOOTSTRAP_PID', os.getpid(), flush=True)
