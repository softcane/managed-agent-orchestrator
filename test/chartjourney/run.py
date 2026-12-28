"""Exercise real Helm ownership, upgrade rejection, a simulated task and retained data."""
import json
import os
from pathlib import Path
import re
import ssl
import subprocess
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
CONTEXT, NAMESPACE = os.environ['MAO_CHART_CONTEXT'], os.environ['MAO_CHART_NAMESPACE']
OUT = Path(os.environ['MAO_CHART_EVIDENCE'])
TLS = ssl.create_default_context(cafile=os.environ['MAO_CHART_CA'])
FORWARDS = []


def run(args, label=None, okay=True):
    p = subprocess.run(args, capture_output=True, text=True, timeout=360)
    if label:
        (OUT / (label + '.log')).write_text(p.stdout + p.stderr)
    if okay and p.returncode:
        raise RuntimeError(f'{label or args[0]} failed: {p.stderr[-1200:]}')
    return p


def kube(*args, namespace=NAMESPACE):
    return ['kubectl', '--context', CONTEXT, '-n', namespace, *args]


def read(*args):
    return run(kube(*args)).stdout.strip()


def until(label, fn, seconds=120):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(.5)
    raise RuntimeError('Timed out: ' + label)


def forward(resource, port):
    path = OUT / f'forward-{len(FORWARDS)}.log'
    with path.open('w') as stream:
        p = subprocess.Popen(kube('port-forward', '--address', '127.0.0.1', resource, ':'+str(port)), stdout=stream, stderr=stream)
    FORWARDS.append(p)
    match = until('port-forward', lambda: re.search(r'127\.0\.0\.1:(\d+) ->', path.read_text()))
    return '127.0.0.1:' + match[1]


def request(url, body=None, key=None):
    headers = {'Content-Type': 'application/json'}
    if key:
        headers['Idempotency-Key'] = key
    payload = json.dumps(body).encode() if body is not None else None
    with urllib.request.urlopen(urllib.request.Request(url, payload, headers), context=TLS, timeout=10) as r:
        raw = r.read()
        return json.loads(raw) if raw else {}


def worker():
    return {'build': 'v1', 'image': os.environ['MAO_CHART_IMAGE'], 'imagePullPolicy': 'Never', 'replicas': 1,
            'extraEnv': [{'name': 'SSL_CERT_FILE', 'value': '/fixture/tls.crt'}],
            'extraVolumes': [{'name': 'fixture', 'secret': {'secretName': 'fixture-tls'}}],
            'extraVolumeMounts': [{'name': 'fixture', 'mountPath': '/fixture', 'readOnly': True}],
            'sidecars': [{'name': 'provider', 'image': os.environ['MAO_CHART_SIM_IMAGE'], 'imagePullPolicy': 'Never',
                          'volumeMounts': [{'name': 'fixture', 'mountPath': '/tls', 'readOnly': True}],
                          'securityContext': {'allowPrivilegeEscalation': False, 'capabilities': {'drop': ['ALL']}}}]}


def catalog():
    resources = [
        ('Profile', 'chart', {'provider': 'OpenAI', 'agentID': 'fixture_agent', 'environmentID': 'fixture_template',
                             'account': 'fixture', 'mode': 'ProviderHosted'}),
        ('WorkflowTemplate', 'chart', {'timeout': '10m', 'reviewRequired': False,
                                     'coordinator': {'profileRef': {'name': 'chart'}, 'instructions': 'Save the simulated result.', 'outputKinds': {'answer': 'Text'}}}),
    ]
    path = OUT/'catalog.json'
    items = [
        {'apiVersion': 'orchestration.softcane.io/v1alpha1', 'kind': kind,
         'metadata': {'name': name, 'namespace': NAMESPACE}, 'spec': spec} for kind, name, spec in resources]
    path.write_text(json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': items}))
    run(kube('apply', '-f', str(path)), 'catalog')
    return items


def verify_catalog_boundaries(api, provider, profile, workflow):
    for label, obj, patch, reason in [
        ('gemini', profile, {'provider': 'Gemini'}, 'Unsupported value: "Gemini"'),
        ('old-profile', profile, {'timeoutSeconds': 10}, 'timeoutSeconds and spendControl were removed'),
        ('old-workflow', workflow, {'limits': {'maxAssignments': 2}}, 'durable and limits were removed'),
    ]:
        rejected = run(kube('patch', obj['kind'].lower(), 'chart', '--type=merge', '--dry-run=server',
                            '-p', json.dumps({'spec': patch})), 'reject-'+label, okay=False)
        assert rejected.returncode and reason in rejected.stderr, rejected.stderr

    def create(obj, name, spec, namespace=NAMESPACE):
        path = OUT / f'{name}-{obj["kind"]}.json'
        path.write_text(json.dumps({**obj, 'metadata': {'name': name, 'namespace': namespace}, 'spec': spec}))
        run(kube('create', '-f', str(path), namespace=namespace))

    # One template references a valid Profile that only exists outside the installation.
    # The other templates require an unconfigured account or compute mode.
    external = {'provider': 'OpenAI', 'agentID': 'fixture_agent', 'account': 'fixture', 'mode': 'CustomerManaged'}
    sandbox = {'templateRef': {'name': 'worker'}, 'containerName': 'worker',
               'credentialRef': {'name': 'worker', 'key': 'key'}}
    cases = [
        ('foreign', 'default', profile['spec'], 404),
        ('no-account', NAMESPACE, {**profile['spec'], 'account': 'unconfigured'}, 400),
        ('no-worker', NAMESPACE, external, 400),
        ('no-sandbox', NAMESPACE, {**external, 'mode': 'OrchestratorManaged', 'sandbox': sandbox}, 400),
    ]
    results = {}
    for name, namespace, spec, expected in cases:
        create(profile, name, spec, namespace)
        coordinator = {**workflow['spec']['coordinator'], 'profileRef': {'name': name}}
        create(workflow, name, {**workflow['spec'], 'coordinator': coordinator})
        try:
            request(f'{api}/v1/namespaces/{NAMESPACE}/tasks',
                    {'workflow': name, 'goal': 'Reject at admission.', 'checkout': []}, 'reject-'+name)
        except urllib.error.HTTPError as error:
            assert error.code == expected, (name, error.code)
            results[name] = error.code
        else:
            raise AssertionError('unexpected admission: '+name)
    stats = request(provider+'/fixture/stats')
    assert stats['creates'] == stats['queue_polls'] == 0, stats
    (OUT/'admission.json').write_text(json.dumps({'http_status': results, 'provider': stats}, indent=2))


def task(api, key):
    url = api+'/v1/namespaces/'+NAMESPACE+'/tasks'
    body = {'workflow': 'chart', 'goal': 'Return a simulated verification result.', 'checkout': []}
    receipt = request(url, body, key)
    assert request(url, body, key) == receipt
    task_url = url+'/'+receipt['task_id']
    def member():
        members = request(task_url)['graph']['members']
        return next((m for m in members if m.get('session_id')), None)
    return task_url, until('native session', member)


def inject(provider, member, identifier, name, args):
    request(provider+'/fixture/call', {'session': member['session_id'], 'call': {'id': identifier, 'name': name, 'arguments': args}})
    def reply():
        rows = request(provider+'/fixture/sessions')
        return next((s.get('replies', {}).get(identifier) for s in rows if s['id'] == member['session_id']), None)
    result = until('tool reply', reply)
    assert not result['is_error'], result


def finish(provider, url, member):
    inject(provider, member, 'plan', 'workflow_plan', {'text': 'Save the fixture answer.', 'work_item_ids': [member['id']], 'objections': [], 'abandoned': []})
    inject(provider, member, 'finish', 'workflow_result', {'outcome': 'success', 'complete_task': True, 'test_report': 'simulated fixture',
           'outputs': [{'name': 'answer', 'kind': 'text', 'content': 'chart lifecycle verified'}]})
    view = until('closed task', lambda: (v if (v := request(url))['state'] == 'completed' and v['graph']['state'] == 'closed' else None))
    result = request(url+'/results/'+view['graph']['latest_result_id'])
    assert result['outputs'][0]['content'] == 'chart lifecycle verified'
    assert next(s for s in request(provider+'/fixture/sessions') if s['id'] == member['session_id'])['deleted']
    return view


def deny_foreign_read(url):
    try:
        request(url.replace('/namespaces/'+NAMESPACE+'/', '/namespaces/default/'))
    except urllib.error.HTTPError as error:
        assert error.code == 404, error.code
    else:
        raise AssertionError('task data was readable in another namespace')


def verify_profile_edit(api, provider, url, member):
    deny_foreign_read(url)
    edit = {'agentID': 'next_agent', 'environmentID': 'next_template'}
    run(kube('patch', 'profile', 'chart', '--type=merge', '-p', json.dumps({'spec': edit})), 'edit-profile')
    replay_url, replay = task(api, 'chart-task')
    assert replay_url == url and replay['session_id'] == member['session_id']
    first = finish(provider, url, member)
    deny_foreign_read(url+'/results/'+first['graph']['latest_result_id'])
    next_url, second_member = task(api, 'chart-task-after-edit')
    assert next_url != url and second_member['session_id'] != member['session_id']
    second = finish(provider, next_url, second_member)
    sessions = request(provider+'/fixture/sessions')
    bindings = []
    for view, agent, template in [(first, 'fixture_agent', 'fixture_template'),
                                 (second, edit['agentID'], edit['environmentID'])]:
        current, = view['graph']['members']
        assert current['mode'] == 'ProviderHosted' and not current.get('sandbox_name')
        assert (current['agent_id'], current['environment_id']) == (agent, template)
        session, = [s for s in sessions if s['id'] == current['session_id']]
        assert session['agent'] == agent and session['deleted']
        bindings.append({key: current[key] for key in ('session_id', 'mode', 'agent_id', 'environment_id')})
    stats = request(provider+'/fixture/stats')
    assert stats['creates'] == stats['deletes'] == len(sessions) == 2, stats
    assert stats['queue_polls'] == stats['reusable_deletes'] == 0, stats
    (OUT/'profile-edit.json').write_text(json.dumps({'bindings': bindings, 'provider': stats}, indent=2))


def customer_configuration():
    # Compare object metadata without retaining the contents of the customer's Secret.
    return {resource: read('get', resource, '-o', 'jsonpath={.metadata.uid}/{.metadata.resourceVersion}')
            for resource in ('secret/mao-secrets', 'configmap/mao-config')}


def verify_hosted_preflight():
    preflight = ['env', 'MAO_PREFLIGHT_BUILD=v1', 'MAO_TEMPORAL_CLI_ADDRESS='+forward('svc/temporal', 7233),
                 'bash', str(ROOT/'hack/preflight.sh'), CONTEXT, NAMESPACE, 'standard']
    run(preflight, 'preflight')
    result = run([*preflight, '--enable-sandbox'], 'reject-sandbox-preflight', okay=False)
    assert result.returncode and 'Cannot list sandboxtemplates.extensions.agents.x-k8s.io' in result.stderr


def verify_sandbox_denials():
    # Discovery cannot resolve these resources on a hosted-only cluster.
    # Ask the authorizer directly so missing CRDs cannot mask excess grants.
    for group, resource, verbs in [('agents.x-k8s.io', 'sandboxes', ['get', 'create', 'delete']),
                                   ('extensions.agents.x-k8s.io', 'sandboxtemplates', ['get'])]:
        for verb in verbs:
            review = {'apiVersion': 'authorization.k8s.io/v1', 'kind': 'SubjectAccessReview',
                      'spec': {'user': f'system:serviceaccount:{NAMESPACE}:managed-agent-orchestrator',
                               'groups': ['system:serviceaccounts', f'system:serviceaccounts:{NAMESPACE}', 'system:authenticated'],
                               'resourceAttributes': {'namespace': NAMESPACE, 'group': group,
                                                      'resource': resource, 'verb': verb}}}
            path = OUT / f'deny-{verb}-{resource}.json'
            path.write_text(json.dumps(review))
            status = json.loads(read('create', '-f', str(path), '-o', 'json'))['status']
            assert status['allowed'] is False and not status.get('evaluationError'), status
            path.with_suffix('.status.json').write_text(json.dumps(status))


def main():
    if not __debug__:
        raise RuntimeError('Chart verification requires Python assertions')
    original_config = customer_configuration()
    values = {'worker': worker(), 'storage': {'className': 'standard', 'accessMode': 'ReadWriteOnce'}}
    path = OUT / 'values.json'
    path.write_text(json.dumps(values))
    chart = os.environ.get('MAO_CHART_PACKAGE', str(ROOT/'charts/managed-agent-orchestrator'))
    args = ['mao', chart, '--kube-context', CONTEXT, '-n', NAMESPACE, '-f', str(path), '--wait', '--timeout', '180s']
    run(['helm', 'install', *args], 'install')
    crds = read('get', 'crds', '-o', 'name').splitlines()
    assert not any('agents.x-k8s.io' in name for name in crds), crds
    assert {name.rsplit('/', 1)[-1] for name in crds if name.endswith('.orchestration.softcane.io')} == {
        'profiles.orchestration.softcane.io', 'workflowtemplates.orchestration.softcane.io'}
    (OUT/'crds.json').write_text(json.dumps(crds, indent=2))
    user = '--as=system:serviceaccount:'+NAMESPACE+':managed-agent-orchestrator'
    for resource in ('profiles.orchestration.softcane.io', 'workflowtemplates.orchestration.softcane.io'):
        spec = json.loads(read('get', 'crd', resource, '-o', 'json'))['spec']
        version, = spec['versions']
        assert spec['scope'] == 'Namespaced' and version['name'] == 'v1alpha1' and version['served'] and version['storage']
        assert read('auth', 'can-i', 'get', resource, user) == 'yes'
        result = run(kube('auth', 'can-i', 'get', resource, user, namespace='default'),
                     'deny-foreign-'+resource, okay=False)
        assert result.returncode == 1 and result.stdout.strip() == 'no', result.stderr
    verify_sandbox_denials()
    for verb, resource in [('create', 'secrets'), ('delete', 'pods'), ('create', 'networkpolicies'),
                           ('create', 'persistentvolumeclaims'), ('patch', 'profiles'), ('patch', 'workflowtemplates')]:
        result = run(kube('auth', 'can-i', verb, resource, user), f'deny-{verb}-{resource}', okay=False)
        assert result.returncode == 1 and result.stdout.strip() == 'no', result.stderr
    result = run(kube('auth', 'can-i', 'create', 'pods', '--subresource=exec', user), 'deny-pod-exec', okay=False)
    assert result.returncode == 1 and result.stdout.strip() == 'no', result.stderr
    api = 'http://'+forward('svc/mao-http', 8080)
    request(api+'/readyz')
    verify_hosted_preflight()
    pod = read('get', 'pods', '-l', 'orchestration.softcane.io/build=v1', '-o', 'jsonpath={.items[0].metadata.name}')
    assert read('get', 'pod', pod, '-o', 'jsonpath={.spec.serviceAccountName}') == 'managed-agent-orchestrator'
    uid = read('get', 'pod', pod, '-o', 'jsonpath={.metadata.uid}')
    pvc_uid = read('get', 'pvc', 'mao-data', '-o', 'jsonpath={.metadata.uid}')
    provider = 'https://'+forward('pod/'+pod, 8443)
    profile, workflow = catalog()
    verify_catalog_boundaries(api, provider, profile, workflow)
    url, member = task(api, 'chart-task')
    rejected = run(['helm', 'upgrade', *args], 'reject-upgrade', okay=False)
    assert rejected.returncode and 'requires a fresh installation' in rejected.stderr, rejected.stderr
    rejected = run(['bash', str(ROOT/'hack/deploy.sh'), 'apply', CONTEXT, NAMESPACE, 'v2',
                    os.environ['MAO_CHART_IMAGE'], 'standard', 'ReadWriteOnce'], 'reject-manifest', okay=False)
    assert rejected.returncode and 'requires a fresh installation' in rejected.stderr, rejected.stderr
    assert read('get', 'pod', pod, '-o', 'jsonpath={.metadata.uid}') == uid
    verify_profile_edit(api, provider, url, member)
    run(['helm', 'uninstall', 'mao', '--kube-context', CONTEXT, '-n', NAMESPACE, '--wait', '--timeout', '180s'], 'uninstall')
    reused = run(['helm', 'install', *args], 'reject-retained-claim', okay=False)
    assert reused.returncode and 'mao-data claim already exists' in reused.stderr, reused.stderr
    assert read('get', 'pvc', 'mao-data', '-o', 'jsonpath={.metadata.uid}') == pvc_uid
    assert read('get', 'deployments', '-l', 'app.kubernetes.io/instance=mao', '-o', 'name') == ''
    assert read('get', 'secret', 'mao-secrets', '-o', 'name') == 'secret/mao-secrets'
    assert read('get', 'configmap', 'mao-config', '-o', 'name') == 'configmap/mao-config'
    assert customer_configuration() == original_config
    (OUT/'retained-config.json').write_text(json.dumps(original_config, indent=2))
    assert read('get', 'crd', 'workflowtemplates.orchestration.softcane.io', '-o', 'name')
    (OUT/'summary.json').write_text(json.dumps({'installed': True, 'upgrade_rejected': True, 'hosted_only': True,
        'task_completed': True, 'retained_claim_reuse_rejected': True, 'uninstall_retained_data_and_external_configuration': True,
        'namespace_isolated': True, 'profile_frozen': True, 'gemini_rejected': True, 'legacy_fields_rejected': True,
        'hosted_preflight_passed': True, 'sandbox_preflight_rejected': True, 'manifest_reinstall_rejected': True,
        'real_provider_calls': False}, indent=2))
    print('Helm installation, upgrade rejection, simulated task and retained-data uninstall passed.')


try:
    main()
finally:
    for process in FORWARDS:
        process.terminate()
    for process in FORWARDS:
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
