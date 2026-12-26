"""Exercise the machine entry, management and adapter without starting a cluster."""
import copy
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from ride.deployment import Deployment, main, validate_plan
from ride.runtime import Runtime
from ride.serve_model import Adapter

EXAMPLES = Path(__file__).resolve().parents[1] / 'examples'


@pytest.fixture
def plan(tmp_path):
    config = json.loads((EXAMPLES / 'serve-deployment.json').read_text())
    config['ray']['cluster_config'] = str(EXAMPLES / 'serve-cluster.json')
    config['management']['state_file'] = str(tmp_path / 'state.json')
    return config


def test_validate_example_without_ray(tmp_path, capsys):
    main(['validate', str(EXAMPLES / 'serve-deployment.json'), str(tmp_path / 'output')])
    assert json.loads(capsys.readouterr().out)['status'] == 'PASS'
    assert not (tmp_path / 'output').exists()


def test_no_proxy_on_shared_cluster(plan):
    plan['ray']['mode'] = 'existing'
    with pytest.raises(ValueError, match='dedicated'):
        validate_plan(plan)
    plan['model_services'][0]['serve']['start_proxy'] = False
    validate_plan(plan)


@pytest.mark.parametrize('case', ['default_stop', 'wrong_head', 'stop', 'missing_marker', 'private_key'])
def test_bootstrap_conflicts_before_effects(plan, tmp_path, case):
    cluster = json.loads(Path(plan['ray']['cluster_config']).read_text())
    if case == 'private_key':
        cluster['auth']['ssh_private_key'] = '/example/key'
    if case == 'default_stop':
        del cluster['worker_start_ray_commands']
    if case == 'wrong_head':
        cluster['provider']['head_ip'] = '10.0.0.20'
    if case == 'stop':
        cluster['worker_start_ray_commands'].insert(0, 'ray stop')
    if case == 'missing_marker':
        cluster['head_start_ray_commands'] = ['ray start --head']
    path = tmp_path / 'invalid.json'
    path.write_text(json.dumps(cluster))
    plan['ray']['cluster_config'] = str(path)
    with pytest.raises(ValueError):
        validate_plan(plan)


def test_serve_machine_lifecycle(plan, tmp_path):
    ray = Mock()
    jobs = {}
    stopped = []
    def submit(**kwargs):
        jobs[kwargs['submission_id']] = kwargs
        return kwargs['submission_id']

    def info(job):
        return SimpleNamespace(entrypoint=jobs[job]['entrypoint'], metadata=jobs[job].get('metadata'),
                               status=SimpleNamespace(value='STOPPED' if job in stopped else 'RUNNING'))

    ray.submit_job.side_effect = submit
    ray.get_job_info.side_effect = info
    ray.get_job_status.side_effect = lambda job: info(job).status
    ray.stop_job.side_effect = lambda job: stopped.append(job) or True
    client = Mock()
    launcher = Mock()
    deployment = Deployment(plan, tmp_path, ray_factory=lambda _: ray,
                            management_factory=lambda _: client, run=launcher)
    meta = deployment.management_submission()
    config = json.loads((tmp_path / 'management' / 'ride-deployment.json').read_text())
    assert meta['runtime_env']['env_vars']['RAY_API_SERVER_ADDRESS'] == config['ray_address']
    runtime = Runtime(config, ray)
    client.status.side_effect = runtime.snapshot
    client.models.start.side_effect = lambda *a, **kw: runtime.start_instance('model_services', *a, **kw)
    client.models.describe.side_effect = lambda name: runtime.describe('model_services', name)
    client.models.stop.side_effect = lambda name, **kw: runtime.stop_instance('model_services', name, **kw)
    nodes = [SimpleNamespace(node_ip=f'10.0.0.{n}', node_id=str(n), is_head_node=n == 10,
                             resources_total={'ride-lab-head': 1, 'NPU': 1, 'CPU': 4}) for n in (10, 11, 12)]
    state = Mock()
    state.list_nodes.return_value = nodes
    try:
        with patch.dict(sys.modules, {'ray.util.state': state}), \
                patch.object(Adapter, 'probe_runtime', return_value={'model_ready': True}) as probe, \
                patch.object(Adapter, 'deleted', return_value=True) as deleted:
            nodes[-1].node_ip = '10.0.0.42'
            with pytest.raises(ValueError, match='membership'):
                deployment.up()
            assert not jobs
            nodes[-1].node_ip = '10.0.0.12'
            nodes[-1].resources_total['NPU'] = 0
            with pytest.raises(ValueError, match='bounds'):
                deployment.up()
            assert not jobs
            nodes[-1].resources_total['NPU'] = 1
            assert deployment.up()['status'] == 'PASS'
            deployment.up()
            assert len(jobs) == 2 and launcher.call_count == 4
            assert [call.args[0][0] for call in launcher.call_args_list] == ['ssh'] * 3 + ['ray']
            model_job = list(jobs)[1]
            assert probe.call_args.args[2] == model_job
            assert jobs[model_job]['runtime_env']['env_vars']['RIDE_SERVE_SUBMISSION_ID'] == model_job
            assert 'ride.serve_model' in jobs[model_job]['entrypoint']
            nodes[-1].node_id = 'replacement'
            with pytest.raises(ValueError, match='identities'):
                deployment.up()
            nodes[-1].node_id = '12'
            deployment.stop()
            deleted.assert_called_once_with(config['ray_address'], model_job)
            assert stopped == [model_job, meta['submission_id']]
    finally:
        runtime.close()
        deployment.close()


def test_foreign_serve_config_denied(plan):
    ray = Mock()
    spec = plan['model_services'][0]
    config = dict(plan['management'], serve_service=copy.deepcopy(spec))
    runtime = Runtime(config, ray)
    try:
        spec['serve']['models'][0]['model'] = '/another'
        with pytest.raises(ValueError, match='frozen'):
            runtime.start_instance('model_services', spec['id'], spec)
        ray.submit_job.assert_not_called()
    finally:
        runtime.close()
