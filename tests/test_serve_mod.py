import asyncio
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


def test_actor_task_response_and_cleanup(model):
    replica = bridge.ModReplica.__new__(bridge.ModReplica)
    replica.model = model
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
    proc.wait.side_effect = [asyncio.CancelledError, -15]
    with patch.object(asyncio, 'create_subprocess_exec', return_value=proc), \
            patch.object(bridge.os, 'killpg') as kill, pytest.raises(asyncio.CancelledError):
        asyncio.run(bridge._execute(['fixture'], {}, tmp_path))
    kill.assert_called_once_with(proc.pid, bridge.signal.SIGTERM)
