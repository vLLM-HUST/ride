"""Run the catalog's single-request Ascend MOD in its own environment.

The extension manager owns bundle discovery and compatibility. RIDE passes a
fixed recipe and the Ray-assigned device to the installed console command.
"""
import asyncio
import base64
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile

U2 = 'org.gennova.internlumina-u2'


def validate_model(model):
    mod = model['mod']
    if (not isinstance(mod, dict) or set(mod) - {'id', 'version', 'venv', 'source', 'config', 'atoken'}
            or mod.get('id') != U2 or mod.get('version') != '0.1.1'):
        raise ValueError('Expected the InternLumina-U2 0.1.1 runtime bridge')
    for field in ('venv', 'source', 'config', 'atoken'):
        if field == 'atoken' and field not in mod:
            continue
        if not isinstance(mod.get(field), str) or not Path(mod[field]).is_absolute():
            raise ValueError('Expected an absolute MOD path for ' + field)
    if (model.get('args') or model.get('max_ongoing_requests', 1) != 1
            or model['ray_actor_options'].get('resources', {}).get('NPU') != 1):
        raise ValueError('U2 requires one NPU and one ongoing request per replica')


def validate_task(payload):
    if (not isinstance(payload, dict) or set(payload) != {'model', 'task', 'prompt'}
            or payload['task'] not in ('text', 't2i') or not isinstance(payload['prompt'], str)
            or not payload['prompt'].strip() or len(payload['prompt']) > 4096
            or '\x00' in payload['prompt']):
        raise ValueError('Expected model, text/t2i task and a prompt of 1 to 4096 characters')
    payload['prompt'].encode('utf-8')


# Probe in the dedicated Python, without importing the MOD or Torch into Ray.
_CHECK = """
from importlib.metadata import version
import sys
from vllm_hust_ext.config import load_config
from vllm_hust_ext.core import plan_for
from vllm_hust_ext.discovery import discover_bundles
name, expected = sys.argv[1:]
config = load_config()
if sys.version_info[:2] != (3, 12) or version('vllm-hust-ext') != '0.3.1.dev1':
    raise RuntimeError('Incompatible extension host')
if config.enabled != (name,):
    raise RuntimeError('Expected only the requested MOD to be enabled')
bundle, = discover_bundles((name,))
if bundle.distribution_version != expected or bundle.manifest.bundle_version != expected:
    raise RuntimeError('MOD version differs')
if not plan_for(bundle, config.extension(name)).generated_config.get('enabled'):
    raise RuntimeError('No enabled launch plan')
"""


def _environment(mod):
    env = os.environ.copy()
    for key in ('PYTHONPATH', 'PYTHONHOME', 'RAY_AUTH_TOKEN', 'RAY_AUTH_TOKEN_PATH',
                'ATOKEN_MODEL_PATH', 'VLLM_PLUGINS'):
        env.pop(key, None)
    env.update(VIRTUAL_ENV=mod['venv'], U2_SOURCE=mod['source'],
               VLLM_HUST_EXT_CONFIG=mod['config'], PYTHONNOUSERSITE='1',
               PATH=mod['venv'] + '/bin:' + env.get('PATH', ''))
    if 'atoken' in mod:
        env['ATOKEN_MODEL_PATH'] = mod['atoken']
    return env


def _preflight(mod):
    subprocess.run([mod['venv'] + '/bin/python', '-I', '-c', _CHECK, mod['id'], mod['version']],
                   env=_environment(mod), check=True, timeout=30)


def _command(model, payload, directory):
    validate_task(payload)
    if payload['model'] != model['id']:
        raise ValueError('Wrong model')
    mod = model['mod']
    command = [mod['venv'] + '/bin/vllm-hust-u2', '--graph', payload['task'],
               '--checkpoint', model['model'], '--user_text=' + payload['prompt'],
               '--output_dir', str(directory)]
    if payload['task'] == 'text':
        return command + ['--gen_length', '64', '--block_length', '32', '--timesteps', '32']
    if 'atoken' not in mod:
        raise ValueError('Image generation requires configured AToken weights')
    return command + ['--image_height', '512', '--image_width', '512', '--timesteps', '96',
                      '--cfg_scale', '4', '--temperature', '0.9', '--seed', '42']


def _output(directory, task):
    pattern = 'text_result_*.txt' if task == 'text' else 't2i_*.png'
    paths = list(directory.glob(pattern))
    if len(paths) != 1 or paths[0].is_symlink() or not paths[0].is_file() or paths[0].stat().st_size > 4 << 20:
        raise RuntimeError('Expected one bounded MOD result')
    data = paths[0].read_bytes()
    if task == 'text':
        _, marker, text = data.decode().partition('=== Generated ===\n')
        if marker and text.strip():
            return {'text': text.strip()}
    elif data.startswith(b'\x89PNG\r\n\x1a\n') and data[16:24] == b'\x00\x00\x02\x00' * 2 and data.endswith(b'IEND\xaeB`\x82'):
        return {'b64_json': base64.b64encode(data).decode('ascii')}
    raise RuntimeError('Missing text or invalid 512x512 PNG')


async def _execute(command, env, directory):
    from . import serve_model
    proc = await asyncio.create_subprocess_exec(
        sys.executable, '-I', str(Path(serve_model.__file__).resolve()), '--engine', str(os.getpid()), *command,
        env=env, cwd=directory, start_new_session=True)
    try:
        if await proc.wait():
            raise RuntimeError('MOD process failed')
    finally:
        if proc.returncode is None:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
                await asyncio.wait_for(proc.wait(), 20)
            except asyncio.TimeoutError:
                os.killpg(proc.pid, signal.SIGKILL)
                await proc.wait()
            except ProcessLookupError:
                await proc.wait()


class ModReplica:
    def __init__(self, model):
        import ray
        validate_model(model)
        device = os.environ.get('ASCEND_RT_VISIBLE_DEVICES', '')
        if not device.isdecimal() or ray.get_runtime_context().get_accelerator_ids().get('NPU') != [device]:
            raise RuntimeError('Expected a single Ray-assigned NPU')
        self.model = model
        self.check_health()
        _preflight(model['mod'])

    def check_health(self):
        mod = self.model['mod']
        checkpoint = Path(self.model['model'])
        if (not Path(mod['config']).is_file() or not Path(mod['source']).is_dir()
                or not os.access(mod['venv'] + '/bin/vllm-hust-u2', os.X_OK)
                or not (checkpoint / 'config.json').is_file()
                or len(list(checkpoint.glob('*.safetensors'))) != 7
                or not any(checkpoint.glob('*.safetensors.index.json'))
                or ('atoken' in mod and not Path(mod['atoken']).is_file())):
            raise RuntimeError('Incomplete MOD environment or model assets')

    async def __call__(self, path, body):
        with tempfile.TemporaryDirectory(prefix='ride-task-') as temp:
            directory = Path(temp)
            try:
                payload = json.loads(body)
                command = _command(self.model, payload, directory)
            except ValueError:
                status, result = 400, {'error': 'Unsupported task or missing AToken configuration'}
            else:
                await _execute(command, _environment(self.model['mod']), directory)
                status = 200
                result = dict(model=payload['model'], task=payload['task'],
                              **_output(directory, payload['task']))
        yield status, 'application/json'
        yield json.dumps(result).encode()
