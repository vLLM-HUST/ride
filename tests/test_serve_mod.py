import asyncio
import hashlib
import os
import json
from pathlib import Path
import sys
from unittest.mock import AsyncMock, patch

import pytest

from ride import serve_mod as bridge


@pytest.fixture
def model():
    plan = json.loads((Path(__file__).parents[1] / 'examples/serve-lumina.json').read_text())
    return plan['model_services'][0]['serve']['models'][0]


def task(name='text'):
    return dict(model='lumina', task=name, prompt='--output_dir=/untrusted')


def test_task_contract(model, tmp_path):
    bridge.validate_model(model)
    text = bridge._command(model, task(), tmp_path)
    assert text[:3] == ['/opt/lumina/venv/bin/vllm-hust-u2', '--graph', 'text']
    assert '--user_text=--output_dir=/untrusted' in text
    assert text[text.index('--output_dir')+1] == str(tmp_path)
    assert '--image_width' in bridge._command(model, task('t2i'), tmp_path)
    del model['mod']['atoken']
    with pytest.raises(ValueError, match='AToken'):
        bridge._command(model, task('t2i'), tmp_path)
    for payload in (task('edit'), dict(task(), prompt=' '), dict(task(), prompt='a'*4097),
                    dict(task(), checkpoint='/tmp'), dict(task(), model='other')):
        with pytest.raises(ValueError):
            bridge._command(model, payload, tmp_path)


def test_isolation(model, monkeypatch):
    monkeypatch.setenv('RAY_AUTH_TOKEN', 'fixture')
    monkeypatch.setenv('PYTHONPATH', '/other')
    env = bridge._environment(model['mod'])
    assert 'PYTHONPATH' not in env and 'RAY_AUTH_TOKEN' not in env
    assert env['VLLM_HUST_EXT_CONFIG'] == model['mod']['config']
    for update in ({'version': '0.1.0'}, {'source': '../relative'}, {'id': 'other'}, {'argv': []}):
        with pytest.raises(ValueError):
            bridge.validate_model(dict(model, mod=dict(model['mod'], **update)))


def test_real_child_and_result_contract(tmp_path):
    file = tmp_path / 'text_result_fixture.txt'
    asyncio.run(bridge._execute([sys.executable, '-c',
        "from pathlib import Path;Path('text_result_fixture.txt').write_text('metadata\\n=== Generated ===\\nParis\\n')"],
        {}, tmp_path))
    assert bridge._output(tmp_path, 'text') == {'text': 'Paris'}
    file.write_text('empty')
    with pytest.raises(RuntimeError):
        bridge._output(tmp_path, 'text')
    (tmp_path / 't2i_bad.png').write_bytes(b'bad')
    with pytest.raises(RuntimeError):
        bridge._output(tmp_path, 't2i')


def test_actor_task_response_and_cleanup(replica):
    paths = []
    async def execute(command, env, path):
        paths.append(path)
        (path / 'text_result_a.txt').write_text('=== Generated ===\nParis\n')
    async def request():
        return [item async for item in replica('/v1/tasks', json.dumps(task()))]
    with patch.object(bridge, '_execute', side_effect=execute):
        headers, data = asyncio.run(request())
    assert headers == (200, 'application/json')
    assert json.loads(data) == {'task': 'text', 'model': 'lumina', 'text': 'Paris'}
    assert len(paths) == 1 and not paths[0].exists()


def test_cancel_terminates_task_group(tmp_path):
    proc = AsyncMock(pid=123, returncode=None)
    proc.wait.side_effect = [asyncio.CancelledError, -15, -15]
    with patch.object(asyncio, 'create_subprocess_exec', return_value=proc), \
            patch.object(bridge.os, 'killpg') as kill, pytest.raises(asyncio.CancelledError):
        asyncio.run(bridge._execute(['fixture'], {}, tmp_path))
    assert [c.args for c in kill.call_args_list] == [(123, bridge.signal.SIGTERM), (123, bridge.signal.SIGKILL)]


@pytest.fixture
def assets(model, tmp_path):
    model["model"] = str(tmp_path)
    model["mod"]["atoken"] = str(tmp_path / "atoken-sod.pt")
    manifest = tmp_path / "weights.json"
    model["mod"]["weights_manifest"] = str(manifest)
    mapping = {str(i): f"model-{i:05d}-of-00007.safetensors" for i in range(1, 8)}
    for name in [*mapping.values(), 'config.json', 'tokenizer_config.json', 'tokenizer.json',
                 'special_tokens_map.json', 'atoken-sod.pt']:
        (tmp_path / name).write_bytes(b'fixture')
    index = tmp_path / 'model.safetensors.index.json'
    index.write_text(json.dumps({'weight_map': mapping}))
    manifest.write_text(json.dumps({p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                    for p in tmp_path.iterdir()}))
    model['mod']['weights_manifest_sha256'] = hashlib.sha256(manifest.read_bytes()).hexdigest()
    return model


@pytest.fixture
def replica(assets, tmp_path):
    mod = assets['mod']
    mod.update(venv=str(tmp_path), config=str(tmp_path / 'config.json'), source=str(tmp_path))
    console = tmp_path / 'bin/vllm-hust-u2'
    console.parent.mkdir()
    console.touch(mode=0o700)
    instance = bridge.ModReplica.__new__(bridge.ModReplica)
    instance.model = assets
    instance.identity = bridge._verify_weights(assets)
    instance.check_health()
    return instance


def test_manifest_must_match_plan(assets):
    mod = assets['mod']
    for value in (None, 3, 'x'*64, '0'*63, '0'*65):
        with pytest.raises(ValueError, match='SHA-256'):
            bridge.validate_model(dict(assets, mod=dict(mod, weights_manifest_sha256=value)))
    manifest = Path(mod['weights_manifest'])
    manifest.write_bytes(manifest.read_bytes() + b' ')
    with pytest.raises(RuntimeError, match='manifest checksum'):
        bridge._verify_weights(assets)


@pytest.mark.parametrize('filename', ['weights.json', 'atoken-sod.pt', 'model-00002-of-00007.safetensors'])
def test_reject_replaced_assets_before_launch(replica, tmp_path, filename):
    path = tmp_path / filename
    stamp = path.stat().st_mtime_ns
    replacement = tmp_path / 'replacement'
    replacement.write_bytes(path.read_bytes())
    os.utime(replacement, ns=(stamp, stamp))
    replacement.replace(path)
    async def request():
        return [item async for item in replica('/v1/tasks', json.dumps(task()))]
    with patch.object(bridge, '_execute') as launch, pytest.raises(RuntimeError, match='assets'):
        asyncio.run(request())
    launch.assert_not_called()


def test_reject_in_place_change_with_restored_mtime(replica, tmp_path):
    path = tmp_path / 'tokenizer.json'
    stamp = path.stat().st_mtime_ns
    path.write_bytes(b'changed')
    os.utime(path, ns=(stamp, stamp))
    with pytest.raises(RuntimeError, match='assets'):
        replica.check_health()


def test_assets_and_index(assets, tmp_path):
    model = assets
    index = tmp_path / 'model.safetensors.index.json'
    mapping = json.loads(index.read_text())['weight_map']
    assert bridge._verify_weights(model)
    for name in ('tokenizer.json', 'atoken-sod.pt'):
        (tmp_path / name).write_bytes(b'')
        with pytest.raises(RuntimeError, match='empty'):
            bridge._verify_weights(model)
        (tmp_path / name).write_bytes(b'fixture')
    (tmp_path / mapping['1']).write_bytes(b'wrong')
    with pytest.raises(RuntimeError, match='checksum'):
        bridge._verify_weights(model)
    mapping['1'] = 'wrong.safetensors'
    index.write_text(json.dumps({'weight_map': mapping}))
    with pytest.raises(RuntimeError, match='index'):
        bridge._verify_weights(model)


def test_png_requires_complete_image(model, tmp_path):
    image = pytest.importorskip('PIL.Image')
    mod = dict(model['mod'], venv=sys.prefix)
    file = tmp_path / 't2i_result.png'
    file.write_bytes(b'\x89PNG\r\n\x1a\n' + b'X'*8 + b'\x00\x00\x02\x00'*2 + b'IEND\xaeB`\x82')
    with pytest.raises(RuntimeError, match='Invalid'):
        bridge._output(tmp_path, 't2i', mod)
    image.new('RGB', (512, 512)).save(file)
    assert bridge._output(tmp_path, 't2i', mod)['b64_json'].startswith('iVBOR')
    file.write_bytes(file.read_bytes()[:-20])
    with pytest.raises(RuntimeError, match='Invalid'):
        bridge._output(tmp_path, 't2i', mod)


def test_descendant_cannot_outlive_cancel(tmp_path):
    async def run():
        # The child ignores SIGTERM, unlike the leader.
        code = """import os, pathlib, signal, time
if os.fork() == 0:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    pathlib.Path('pid').write_text(str(os.getpid()))
time.sleep(15)
"""
        job = asyncio.create_task(bridge._execute([sys.executable, '-c', code], {}, tmp_path))
        for _ in range(100):
            if (tmp_path / 'pid').exists():
                break
            await asyncio.sleep(.02)
        pid = int((tmp_path / 'pid').read_text())
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job
        proc = Path(f'/proc/{pid}/stat')
        for _ in range(100):
            try:
                if proc.read_text().split()[2] == 'Z':
                    return
            except FileNotFoundError:
                return
            await asyncio.sleep(.02)
        pytest.fail('descendant remained running')
    asyncio.run(run())
