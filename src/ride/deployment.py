"""Compose the Ray launcher and public RIDE SDK; never implement policy here.

The deployment process may exit after readiness. Ray owns the management,
model and Controller Jobs. The journal is on the operator side; management
state lives on the explicitly pinned node's persistent filesystem.
"""
import argparse
from contextlib import contextmanager
import copy
import fcntl
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import shlex
import subprocess
import time
from urllib.error import URLError
from urllib.parse import urlsplit

from .sdk import Journal, PeerClient, RideClient, UnknownOutcome
from .sdk.journal import canonical


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def validate_resources(spec):
    resources = spec.get('resources', {})
    if not isinstance(resources, dict) or any(
            not isinstance(key, str) or isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or value < 0 for key, value in resources.items()):
        raise ValueError('Finite nonnegative Ray resources required')
    hostname = urlsplit(spec['endpoint']).hostname
    if resources.get('node:' + hostname, 0) <= 0:
        raise ValueError('Explicit endpoint must match its pinned Ray node address')


def validate_plan(plan):
    if not isinstance(plan, dict) or plan.get('schema') != 'ride.deployment/v1':
        raise ValueError('Expected ride.deployment/v1')
    if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}', plan.get('name', '')):
        raise ValueError('Bounded deployment name required')
    timeout = plan.get('readiness_timeout_seconds', 600)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError('Positive operational readiness deadline required')
    ray = plan['ray']; management = plan['management']
    if ray.get('mode') not in ('existing', 'bootstrap'):
        raise ValueError('Explicit Ray mode required')
    RideClient(ray['address']); RideClient(management['endpoint'])
    if management.get('node_ip'):
        if (urlsplit(management['endpoint']).hostname != '127.0.0.1'
                or management['listen'].split(':')[0] != '127.0.0.1'):
            raise ValueError('Separate placement requires loopback management')
        validate_resources(dict(management, endpoint='http://' + management['node_ip']))
    else:
        validate_resources(management)
    if not Path(management['state_file']).is_absolute():
        raise ValueError('Management state_file must be persistent absolute path')
    if not management.get('resources') or not any(
            key.startswith('node:') and value > 0 for key, value in management['resources'].items()):
        raise ValueError('Pin management state to an explicit Ray node resource')
    if 'working_dir' in management.get('runtime_env', {}):
        raise ValueError('Management working_dir is reserved for frozen deployment configuration')
    if not isinstance(management.get('listen'), str) or ':' not in management['listen']:
        raise ValueError('Explicit management listen address required')
    serve_services = []
    models = {}; endpoints = {management['endpoint']}
    for kind in ('model_services', 'controllers'):
        specs = plan.get(kind, [])
        if not isinstance(specs, list):
            raise ValueError('Service specifications must be lists')
        names = set()
        for spec in specs:
            name = spec.get('id', '')
            if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}', name) or name in names:
                raise ValueError('Duplicate or invalid instance identity')
            names.add(name)
            if not spec.get('type') or spec.get('autostart'):
                raise ValueError('Explicit type required; deployment controls startup order')
            if 'job_name_prefix' in spec and (not isinstance(spec['job_name_prefix'], str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,79}', spec['job_name_prefix'])):
                raise ValueError('Invalid explicit Ray Job name prefix')
            RideClient(spec['endpoint'])
            validate_resources(spec)
            if spec['endpoint'] in endpoints:
                raise ValueError('Service endpoints must be distinct')
            endpoints.add(spec['endpoint'])
            if kind == 'model_services':
                if not spec.get('model'):
                    raise ValueError('Explicit model path or identifier required')
                if spec['type'] == 'ray-serve-vllm':
                    from .serve_model import validate
                    validate(spec)
                    if spec['serve'].get('start_proxy') and (
                            ray['mode'] != 'bootstrap' or ray.get('dedicated') is not True):
                        raise ValueError('Starting a Serve proxy requires a dedicated bootstrap')
                    serve_services.append(spec)
                models[name] = spec
            elif spec.get('model_service'):
                model = models.get(spec['model_service'])
                if model is None or spec.get('backend') != model['endpoint']:
                    raise ValueError('Controller model dependency and backend must match')
    if len(serve_services) > 1:
        raise ValueError('Use one Serve application with a shared model catalog')
    if not models:
        raise ValueError('At least one explicit model service required')
    controllers = {spec['id'] for spec in plan.get('controllers', [])}
    bound = set()
    for binding in plan.get('model_bindings', []):
        name = binding.get('controller')
        members = binding.get('model_services')
        if (name not in controllers or name in bound or not isinstance(members, list) or not members
                or any(member not in models for member in members) or len(set(members)) != len(members)
                or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', binding.get('token_env', ''))):
            raise ValueError('Explicit unique Controller/model binding and token environment name required')
        bound.add(name)
    if ray['mode'] == 'bootstrap':
        config = Path(ray['cluster_config'])
        if not config.is_absolute():
            raise ValueError('Absolute Ray cluster config path required')
        # JSON is also valid YAML and allows validation without a new dependency.
        cluster = json.loads(config.read_text())
        provider = cluster.get('provider', {})
        if cluster.get('cluster_name') != plan['name'] or provider.get('type') != 'local':
            raise ValueError('Bootstrap supports an explicitly named on-premise local provider only')
        if not provider.get('head_ip') or not isinstance(provider.get('worker_ips'), list):
            raise ValueError('Explicit head and worker inventory required')
        nodes = [provider['head_ip'], *provider['worker_ips']]
        if len(set(nodes)) != len(nodes):
            raise ValueError('Duplicate cluster node')
        if serve_services:
            validate_serve_cluster(plan, cluster, serve_services[0])
    canonical(plan)  # Reject non-JSON values and NaN before any effect.
    return plan


def validate_serve_cluster(plan, cluster, service):
    provider = cluster['provider']
    head = provider['head_ip']
    nodes = [head, *provider['worker_ips']]
    if 'coordinator_address' in provider or any(
            not isinstance(ip, str) or str(ipaddress.IPv4Address(ip)) != ip for ip in nodes):
        raise ValueError('Dedicated Serve bootstrap requires explicit IPv4 addresses')
    management = plan['management']
    if (management.get('node_ip', urlsplit(management['endpoint']).hostname) != head
            or urlsplit(plan['ray']['address']).hostname != head
            or urlsplit(service['endpoint']).hostname != head):
        raise ValueError('Dashboard, management and Serve must match the inventory head')
    # The local launcher defaults include a global ray stop. Never inherit them.
    for role in ('head', 'worker'):
        commands = cluster.get(role + '_start_ray_commands')
        if not isinstance(commands, list) or not commands or not all(
                isinstance(cmd, str) and cmd.strip() for cmd in commands):
            raise ValueError('Explicit Ray start commands required for ' + role)
        if any(re.search(r'\bray\s+stop\b', cmd) for cmd in commands):
            raise ValueError('Global ray stop is forbidden')
    if not re.fullmatch(r'[a-z_][a-z0-9_-]*', cluster.get('auth', {}).get('ssh_user', '')):
        raise ValueError('Expected a dedicated SSH user')
    if 'ssh_private_key' in cluster['auth']:
        raise ValueError('Do not copy SSH private keys to the head. Use dedicated node identities')
    if plan['name'] + '-head' not in ' '.join(cluster['head_start_ray_commands']):
        raise ValueError('Declare the deployment-specific head resource in Ray start')
    if plan['ray'].get('dedicated') is not True:
        raise ValueError('Serve bootstrap requires a dedicated inventory')


class Deployment:
    def __init__(self, plan, directory, *, ray_factory=None, management_factory=RideClient,
                 run=None):
        self.plan = copy.deepcopy(validate_plan(plan))
        self.serve = next((spec for spec in self.plan['model_services']
                           if spec['type'] == 'ray-serve-vllm'), None)
        if self.serve and ray_factory is None:
            override = os.getenv('RAY_API_SERVER_ADDRESS') or os.getenv('RAY_ADDRESS')
            if override and override != self.plan['ray']['address']:
                raise ValueError('Ray environment overrides the planned Dashboard address')
        self.root = Path(directory).resolve()
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.journal = Journal(self.root / 'deployment.sqlite', 'ride-deployment')
        frozen = copy.deepcopy(self.plan)
        if self.plan['ray']['mode'] == 'bootstrap':
            frozen['cluster_config_sha256'] = hashlib.sha256(
                Path(self.plan['ray']['cluster_config']).read_bytes()).hexdigest()
        self.fingerprint = digest(frozen)
        self.cluster_sha256 = frozen.get('cluster_config_sha256')
        self.identity = 'ride-deployment-' + self.fingerprint
        def bind(state):
            if state and state.get('fingerprint') != self.fingerprint:
                raise ValueError('Deployment configuration conflict; use a new directory')
            state.update(fingerprint=self.fingerprint, plan=frozen)
        try:
            self.journal.mutate(bind)
        except BaseException:
            self.journal.close()
            raise
        self.run = run or (lambda args: subprocess.run(args, check=True, timeout=self.timeout))
        self.ray_factory = ray_factory
        self.management_factory = management_factory
        self.peer_factory = PeerClient
        self.timeout = self.plan.get('readiness_timeout_seconds', 600)

    def close(self):
        self.journal.close()

    @contextmanager
    def locked(self):
        with (self.root / 'deployment.lock').open('a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise ValueError('Another deployment operation is running') from error
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    def ray(self):
        if self.ray_factory is None:
            from ray.job_submission import JobSubmissionClient
            return JobSubmissionClient(self.plan['ray']['address'])
        return self.ray_factory(self.plan['ray']['address'])

    def management(self):
        if self.management_factory is RideClient:
            # Management operations have a finite probe deadline. Inference
            # clients and Controller business waits are outside this client.
            return RideClient(self.plan['management']['endpoint'], timeout=min(self.timeout, 10))
        return self.management_factory(self.plan['management']['endpoint'])

    def wait(self, observe, expected, label):
        deadline = time.monotonic() + self.timeout
        last = None
        while True:
            try:
                last = observe()
            except (URLError, ConnectionError, TimeoutError, OSError) as error:
                last = {'observation_error': type(error).__name__}
            if expected(last):
                return last
            if isinstance(last, dict) and last.get('job_status') in ('FAILED', 'STOPPED', 'SUCCEEDED'):
                raise RuntimeError(label + ' terminated before readiness: ' + canonical(last))
            if time.monotonic() >= deadline:
                raise TimeoutError(label + ' not Ready: ' + canonical(last))
            time.sleep(min(0.25, max(0, deadline - time.monotonic())))

    def verify_management(self, status):
        if isinstance(status, dict) and 'workspace' in status:
            if status.get('workspace') != self.plan['name'] or status.get('name') != self.identity:
                raise ValueError('Management identity conflict; do not adopt foreign service')
            return True
        return False

    def management_submission(self, generation=None):
        if generation is None:
            generation = self.journal.snapshot().get('management_generation', 0)
        config = dict(name=self.identity, workspace=self.plan['name'], deployment='ray',
                      ray_address=self.plan['ray']['address'],
                      state_file=self.plan['management']['state_file'],
                      model_services=[], controllers=[])
        if self.serve:
            config['serve_service'] = dict(self.serve, job_name_prefix=self.serve.get(
                'job_name_prefix', self.serve['id']))
        staging = self.root / 'management'
        staging.mkdir(exist_ok=True)
        path = staging / 'ride-deployment.json'
        content = canonical(config)
        if path.exists() and path.read_text() != content:
            raise ValueError('Staged management configuration changed')
        path.write_text(content)
        environment = copy.deepcopy(self.plan['management'].get('runtime_env', {}))
        environment['working_dir'] = str(staging)
        if self.serve:
            # Ray sets RAY_ADDRESS to GCS inside a Job. Bind nested Jobs to our Dashboard.
            environment.setdefault('env_vars', {})['RAY_API_SERVER_ADDRESS'] = config['ray_address']
        identifier = self.plan['name'] + '-management-' + self.fingerprint[:12]
        if generation:
            identifier += '-g' + str(generation)
        return dict(submission_id=identifier,
                    entrypoint=shlex.join(['python', '-m', 'ride', 'serve', '--config',
                                          'ride-deployment.json', '--listen', self.plan['management']['listen']]),
                    runtime_env=environment, entrypoint_num_cpus=0.1, entrypoint_num_gpus=0,
                    entrypoint_resources=self.plan['management']['resources'],
                    metadata={'ride_deployment': self.fingerprint})

    def verify_capacity(self, resources):
        # Bound aggregate device demand and per-replica fit. Ray owns placement.
        demand = {'NPU': 0, 'GPU': 0}
        for model in self.serve['serve']['models']:
            actor = model['ray_actor_options']
            requested = dict(actor.get('resources', {}), CPU=actor.get('num_cpus', 1),
                             GPU=actor.get('num_gpus', 0))
            if not any(all(node.get(key, 0) >= value for key, value in requested.items())
                       for node in resources):
                raise ValueError('No single Ray node can host replica ' + model['id'])
            count = model.get('num_replicas') or model['autoscaling_config']['max_replicas']
            for device in demand:
                demand[device] += count * requested.get(device, 0)
        for device, count in demand.items():
            if count > sum(node.get(device, 0) for node in resources):
                raise ValueError('Serve replica bounds exceed inventory for ' + device)

    def verify_inventory(self, cluster):
        from ray.util.state import list_nodes
        provider = cluster['provider']
        head = provider['head_ip']
        expected = {head, *provider['worker_ips']}

        def observe():
            nodes = list_nodes(address=self.plan['ray']['address'], filters=[('state', '=', 'ALIVE')],
                               timeout=10, limit=max(len(expected) + 1, 100))
            live = {node.node_ip: node.node_id for node in nodes}
            marker = self.plan['name'] + '-head'
            if any(node.is_head_node and node.resources_total.get(marker) != 1 for node in nodes):
                raise ValueError('Ray head is missing the dedicated deployment resource')
            if (len(live) != len(nodes) or live.keys() - expected
                    or any(node.is_head_node != (node.node_ip == head) for node in nodes)):
                raise ValueError('Unexpected Ray cluster membership or head')
            if live.keys() == expected:
                self.verify_capacity([n.resources_total for n in nodes])
            return live

        live = self.wait(observe, lambda current: set(current) == expected, 'Ray inventory')
        def bind(state):
            if state.setdefault('serve_nodes', live) != live:
                raise ValueError('Ray node identities changed since bootstrap')
        self.journal.mutate(bind)

    def up(self):
        with self.locked():
            if self.journal.snapshot().get('pending_restart'):
                raise ValueError('Resolve the pending management restart with its original operation identifier')
            for binding in self.plan.get('model_bindings', []):
                if not os.environ.get(binding['token_env']):
                    raise ValueError('Missing peer token environment: ' + binding['token_env'])
            if self.journal.snapshot().get('stopping'):
                raise ValueError('Deployment is stopping or stopped; use a new deployment directory')
            if self.plan['ray']['mode'] == 'bootstrap':
                raw = Path(self.plan['ray']['cluster_config']).read_bytes()
                current = hashlib.sha256(raw).hexdigest()
                if current != self.cluster_sha256:
                    raise ValueError('Ray cluster configuration changed after validation')
                args = ['ray', 'up', '-y', '--no-restart', self.plan['ray']['cluster_config']]
                if self.serve:
                    # The launcher must read exactly the bytes whose digest we verified.
                    frozen = self.root / 'cluster.json'
                    frozen.write_bytes(raw)
                    args[-1] = str(frozen)
                self.journal.execute('bootstrap-ray', {'args': args}, lambda: self._bootstrap(args))
            # Ray start returning does not prove that the Jobs HTTP API is up.
            # This is a read-only connection retry, never a Job submission retry.
            ray = self.wait(lambda: {'client': self.ray()},
                            lambda observed: 'client' in observed, 'Ray Jobs API')['client']
            if self.serve and self.plan['ray']['mode'] == 'bootstrap':
                self.verify_inventory(json.loads(raw))
            submission = self.management_submission()
            generation = self.journal.snapshot().get('management_generation', 0)
            operation = 'start-management' + ('-' + str(generation) if generation else '')
            result = self.journal.execute(operation, submission,
                                          lambda: {'job_id': ray.submit_job(**submission)})
            if result.get('job_id') != submission['submission_id']:
                raise ValueError('Management submission identity mismatch')
            self.check_management_job(ray, submission)
            client = self.management()
            self.wait(client.status, self.verify_management, 'management')
            client.require_capabilities('conditional_start', 'conditional_stop')
            for kind, api in [('model_services', client.models), ('controllers', client.controllers)]:
                for spec in self.plan.get(kind, []):
                    operation = 'start-' + kind + '-' + spec['id']
                    started = self.journal.execute(operation, spec, lambda api=api, spec=spec, operation=operation:
                        api.start(spec['id'], dict(spec, job_name_prefix=spec.get('job_name_prefix', spec['id'])),
                                  operation_id=self.fingerprint + ':' + operation,
                                  expected_job_id=None))
                    if not isinstance(started, dict) or not started.get('job_id'):
                        raise ValueError('Service submission identity missing')
                    def ready(observed):
                        if observed.get('job_id') and observed['job_id'] != started['job_id']:
                            raise ValueError('Service Job identity conflict')
                        return observed.get('ready') is True and observed.get('job_id') == started['job_id']
                    self.wait(lambda: api.describe(spec['id']), ready, kind + '/' + spec['id'])
            self.activate_bindings(client)
            result = dict(status='PASS', scope='deployment readiness only',
                          model_request='NOT_RUN', controller_action='NOT_RUN', performance='NOT_RUN',
                          endpoint=self.plan['management']['endpoint'], deployment=self.fingerprint,
                          model_services=[{'id': item['id'], 'endpoint': item['endpoint']}
                                          for item in self.plan['model_services']],
                          controllers=[{'id': item['id'], 'endpoint': item['endpoint']}
                                       for item in self.plan.get('controllers', [])])
            (self.root / 'readiness.json').write_text(json.dumps(result, indent=2) + '\n')
            return result

    def activate_bindings(self, client):
        models = {spec['id']: spec for spec in self.plan['model_services']}
        controllers = {spec['id']: spec for spec in self.plan.get('controllers', [])}
        for binding in self.plan.get('model_bindings', []):
            peer = self.peer_factory(controllers[binding['controller']]['endpoint'],
                                     token=os.environ[binding['token_env']], timeout=10)
            capabilities = peer.get('/control/capabilities')
            if capabilities.get('protocol_version') != '1' or capabilities.get('predeclared_pool_membership') is not True:
                raise ValueError('Controller does not support predeclared model membership')
            for name in binding['model_services']:
                record = client.models.describe(name)
                start = self.journal.execute('start-model_services-' + name, models[name], lambda: None)
                if record.get('ready') is not True or record.get('job_id') != start['job_id']:
                    raise ValueError('Model binding requires Ready exact owned Job identity')
                body = dict(replica=name, job_id=start['job_id'], endpoint=models[name]['endpoint'])
                def activate(body=body, peer=peer):
                    result = peer.post('/control/activate', body)
                    if (result.get('activated') is not True or result.get('replica') != body['replica']
                            or result.get('job_id') != body['job_id']):
                        raise ValueError('Controller membership acknowledgement differs')
                    return result
                self.journal.execute('bind-' + binding['controller'] + '-' + name, body, activate)

    def _bootstrap(self, args):
        if self.serve:
            cluster = json.loads(Path(args[-1]).read_text())
            provider = cluster['provider']
            # Ray's launcher disables SSH host key checking. Check all hosts
            # before allowing it to distribute any artifacts or run setup.
            for ip in [provider['head_ip'], *provider['worker_ips']]:
                self.run(['ssh', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
                          '-o', 'ConnectTimeout=10', cluster['auth']['ssh_user'] + '@' + ip,
                          'command -v rsync && command -v pgrep && '
                          'if pgrep -x "raylet|gcs_server"; then exit 1; else test $? = 1; fi'])
        self.run(args)
        return {'command': args, 'status': 'PASS'}

    def check_management_job(self, ray, submission):
        info = ray.get_job_info(submission['submission_id'])
        if info.entrypoint != submission['entrypoint'] or info.metadata.get('ride_deployment') != self.fingerprint:
            raise ValueError('Management Job identity conflict')
        if info.status.value in ('FAILED', 'STOPPED', 'SUCCEEDED'):
            raise RuntimeError('Management Job terminated; inspect logs and recover explicitly')

    def status(self):
        try:
            observed = self.management().status()
        except (URLError, OSError) as error:
            observed = {'observation_status': 'UNKNOWN', 'observation_error': type(error).__name__}
        else:
            if not self.verify_management(observed):
                raise ValueError('Management identity unavailable')
        return dict(deployment=self.fingerprint, operations=self.journal.operations(),
                    management=observed)

    def restart(self, operation_id):
        """Replace only the owned management Job, reusing its persistent state.

        Explicit operation IDs make operator retries safe. Unknown stop or
        submission results remain UNKNOWN and cannot be bypassed by up.
        """
        if not isinstance(operation_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,63}', operation_id):
            raise ValueError('Explicit bounded restart operation identifier required')
        with self.locked():
            def intent(state):
                if state.get('stopping'):
                    raise ValueError('Deployment is stopping or stopped')
                previous = state.setdefault('restarts', {}).get(operation_id)
                if previous is not None:
                    return previous
                if state.get('pending_restart'):
                    raise ValueError('Another management restart is pending')
                generation = state.get('management_generation', 0)
                previous = {'from': generation, 'to': generation + 1}
                state['restarts'][operation_id] = previous
                state['pending_restart'] = operation_id
                return previous
            operations = {item['operation_id']: item['status'] for item in self.journal.operations()}
            if operations.get('start-management') != 'COMPLETED':
                raise ValueError('No known management submission to restart')
            record = self.journal.mutate(intent)
            if 'result' in record:
                return record['result']
            ray = self.ray(); client = self.management()
            if 'before' in record:
                before = record['before']
            else:
                # Persist once, before stopping. On resume the current API may
                # already be the replacement, or the old API may be offline.
                observed = client.status()
                if not self.verify_management(observed):
                    raise ValueError('Management snapshot unavailable before controlled restart')
                before = {key: observed[key] for key in
                          ('management_pid', 'run_id', 'model_services', 'controllers') if key in observed}
                self.journal.mutate(lambda state: state['restarts'][operation_id].update(before=before))
            old = self.management_submission(record['from'])
            info = ray.get_job_info(old['submission_id'])
            if info.entrypoint != old['entrypoint'] or info.metadata.get('ride_deployment') != self.fingerprint:
                raise ValueError('Management Job identity conflict')
            def stop_old():
                if ray.get_job_info(old['submission_id']).status.value in ('STOPPED', 'FAILED', 'SUCCEEDED'):
                    return {'already_terminal': True}
                return {'stopped': ray.stop_job(old['submission_id'])}
            self.journal.execute('restart-' + operation_id + '-stop', {'job_id': old['submission_id']}, stop_old)
            self.wait(lambda: {'job_status': ray.get_job_info(old['submission_id']).status.value},
                      lambda result: result.get('job_status') in ('STOPPED', 'SUCCEEDED', 'FAILED'),
                      'old management stop')
            new = self.management_submission(record['to'])
            self.journal.execute('start-management-' + str(record['to']), new,
                                 lambda: {'job_id': ray.submit_job(**new)})
            self.check_management_job(ray, new)
            def replacement_ready(observed):
                if not self.verify_management(observed):
                    return False
                if ray.get_job_info(new['submission_id']).status.value != 'RUNNING':
                    return False
                if before.get('management_pid') and observed.get('management_pid') == before['management_pid']:
                    return False
                if before.get('run_id') and observed.get('run_id') != before['run_id']:
                    raise ValueError('Replacement management did not adopt persistent state')
                for kind in ('model_services', 'controllers'):
                    expected = {item['id']: item['job_id'] for item in before.get(kind, [])}
                    actual = {item['id']: item['job_id'] for item in observed.get(kind, [])}
                    if expected != actual:
                        raise ValueError('Replacement management changed owned service identities')
                return True
            self.wait(client.status, replacement_ready, 'replacement management')
            result = {'status': 'PASS', 'scope': 'management replacement readiness only',
                      'old_job_id': old['submission_id'], 'job_id': new['submission_id']}
            def complete(state):
                state['management_generation'] = record['to']
                state['restarts'][operation_id]['result'] = result
                state.pop('pending_restart', None)
            self.journal.mutate(complete)
            return result

    def stop(self):
        """Explicit destructive service stop; preserve Ray and all platform objects."""
        with self.locked():
            if self.journal.snapshot().get('pending_restart'):
                raise ValueError('Resolve pending management restart before stopping services')
            self.journal.mutate(lambda state: state.update(stopping=True))
            ray = self.ray(); client = self.management()
            operations = {item['operation_id']: item['status'] for item in self.journal.operations()}
            if operations.get('stop-management') == 'COMPLETED':
                job = self.management_submission()['submission_id']
                status = ray.get_job_info(job).status.value
                return {'status': 'PASS' if status in ('STOPPED', 'SUCCEEDED', 'FAILED') else 'NOT_RUN',
                        'scope': 'management stop terminal check', 'job_status': status,
                        'cluster_preserved': True}
            if 'start-management' not in operations:
                return {'status': 'PASS', 'scope': 'no management Job submitted', 'cluster_preserved': True}
            if any(value != 'COMPLETED' for key, value in operations.items() if key.startswith('start-')):
                raise UnknownOutcome('Inspect unknown start outcomes before stopping')
            self.check_management_job(ray, self.management_submission())
            if not self.verify_management(client.status()):
                raise ValueError('Management identity unavailable')
            for kind, api in [('controllers', client.controllers), ('model_services', client.models)]:
                for spec in reversed(self.plan.get(kind, [])):
                    start_operation = 'start-' + kind + '-' + spec['id']
                    if start_operation not in operations:
                        continue
                    # Cached journal result; the effect cannot be called again.
                    started = self.journal.execute(start_operation, spec, lambda: None)
                    stop_operation = 'stop-' + kind + '-' + spec['id']
                    self.journal.execute(stop_operation, started, lambda api=api, spec=spec, started=started:
                        api.stop(spec['id'], expected_job_id=started['job_id']))
                    if kind == 'model_services' and spec['type'] == 'ray-serve-vllm':
                        from .serve_model import Adapter
                        def stopped():
                            status = ray.get_job_info(started['job_id']).status.value
                            return {'terminal': status in ('STOPPED', 'SUCCEEDED', 'FAILED'),
                                    'deleted': Adapter.deleted(self.plan['ray']['address'], started['job_id'])}
                        self.wait(stopped, lambda result: result.get('terminal') and result.get('deleted'),
                                  'Serve application removal')
            submission = self.management_submission()
            job = submission['submission_id']
            self.journal.execute('stop-management', {'job_id': job}, lambda: {'stopped': ray.stop_job(job)})
            return {'status': 'PASS', 'scope': 'stop submitted; inspect Job terminal states', 'cluster_preserved': True}


def main(argv=None):
    parser = argparse.ArgumentParser(description='Deploy a complete RIDE service onto explicit machines / existing Ray')
    parser.add_argument('action', choices=['validate', 'up', 'status', 'stop', 'restart'])
    parser.add_argument('plan', type=Path)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--operation-id', help='Required for management restart; reuse on retry')
    args = parser.parse_args(argv)
    deployment = None
    try:
        plan = json.loads(args.plan.read_text())
        if isinstance(plan, dict) and plan.get('ray', {}).get('mode') == 'bootstrap':
            cluster = Path(plan['ray']['cluster_config'])
            if not cluster.is_absolute():
                plan['ray']['cluster_config'] = str((args.plan.parent / cluster).resolve())
        validate_plan(plan)
        if args.action == 'validate':
            print(json.dumps({'status': 'PASS', 'scope': 'configuration only; no remote checks'}))
            return
        deployment = Deployment(plan, args.directory)
        result = deployment.restart(args.operation_id) if args.action == 'restart' else getattr(deployment, args.action)()
        print(json.dumps(result, indent=2))
    except (ValueError, KeyError, TypeError, OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(json.dumps({'status': 'FAIL', 'error': str(error), 'type': type(error).__name__}))
        raise SystemExit(1) from error
    finally:
        if deployment is not None:
            deployment.close()


if __name__ == '__main__':
    main()
