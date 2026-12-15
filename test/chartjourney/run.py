"""Exercise real Helm ownership, Temporal routing, simulated tasks and retained data."""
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


def kube(*args):
    return ['kubectl', '--context', CONTEXT, '-n', NAMESPACE, *args]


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


def worker(image):
    return {'image': image, 'imagePullPolicy': 'Never', 'replicas': 1,
            'extraEnv': [{'name': 'SSL_CERT_FILE', 'value': '/fixture/tls.crt'}],
            'extraVolumes': [{'name': 'fixture', 'secret': {'secretName': 'fixture-tls'}}],
            'extraVolumeMounts': [{'name': 'fixture', 'mountPath': '/fixture', 'readOnly': True}],
            'sidecars': [{'name': 'provider', 'image': os.environ['MAO_CHART_SIM_IMAGE'], 'imagePullPolicy': 'Never',
                          'volumeMounts': [{'name': 'fixture', 'mountPath': '/tls', 'readOnly': True}],
                          'securityContext': {'allowPrivilegeEscalation': False, 'capabilities': {'drop': ['ALL']}}}]}


def install(values, label, expected_error=None):
    path = OUT / (label + '-values.json')
    path.write_text(json.dumps(values))
    args = ['helm', 'upgrade', '--install', 'mao', os.environ.get('MAO_CHART_PACKAGE', str(ROOT/'charts/managed-agent-orchestrator')),
            '--kube-context', CONTEXT, '-n', NAMESPACE, '-f', str(path), '--wait', '--timeout', '180s']
    p = run(args, label, okay=expected_error is None)
    if expected_error is not None:
        assert p.returncode and expected_error in p.stderr, (label, p.stderr)


def catalog():
    resources = [
        ('Agent', 'chart', {'provider': 'OpenAI', 'source': {'id': 'fixture_agent'}}),
        ('Environment', 'chart', {'provider': 'OpenAI', 'source': {'id': 'fixture_template'}}),
        ('Profile', 'chart', {'agentRef': {'name': 'chart'}, 'environmentRef': {'name': 'chart'}, 'account': 'fixture', 'mode': 'Hosted'}),
        ('WorkflowTemplate', 'chart', {'timeout': '10m', 'reviewRequired': False,
                                     'coordinator': {'profileRef': {'name': 'chart'}, 'instructions': 'Save the simulated result.', 'outputKinds': {'answer': 'Text'}}}),
    ]
    path = OUT/'catalog.json'
    path.write_text(json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': [
        {'apiVersion': 'orchestration.softcane.io/v1alpha1', 'kind': kind,
         'metadata': {'name': name, 'namespace': NAMESPACE}, 'spec': spec} for kind, name, spec in resources]}))
    run(kube('apply', '-f', str(path)), 'catalog')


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


def main():
    values = {'activeBuild': 'v1', 'workers': {'v1': worker(os.environ['MAO_CHART_IMAGE_V1'])},
              'storage': {'className': 'standard', 'accessMode': 'ReadWriteOnce'}}
    install(values, 'install-v1')
    api = 'http://'+forward('svc/mao-http', 8080)
    request(api+'/readyz')
    pod1 = read('get', 'pods', '-l', 'orchestration.softcane.io/build=v1', '-o', 'jsonpath={.items[0].metadata.name}')
    uid1 = read('get', 'pod', pod1, '-o', 'jsonpath={.metadata.uid}')
    pvc_uid = read('get', 'pvc', 'mao-data', '-o', 'jsonpath={.metadata.uid}')
    provider1 = 'https://'+forward('pod/'+pod1, 8443)
    temporal = forward('svc/temporal', 7233)
    catalog()
    old_url, old_member = task(api, 'chart-old')
    changed = json.loads(json.dumps(values))
    changed['workers']['v1']['image'] = os.environ['MAO_CHART_IMAGE_V2']
    install(changed, 'reject-image-change', 'already uses another image')
    changed_storage = json.loads(json.dumps(values))
    changed_storage['storage']['existingClaim'] = 'another-claim'
    install(changed_storage, 'reject-storage-switch', 'artifact claim cannot change')
    values['workers']['v2'] = worker(os.environ['MAO_CHART_IMAGE_V2'])
    install(values, 'install-v2')
    assert read('get', 'pod', pod1, '-o', 'jsonpath={.metadata.uid}') == uid1
    assert read('get', 'pvc', 'mao-data', '-o', 'jsonpath={.metadata.uid}') == pvc_uid
    assert read('get', 'service', 'mao-http', '-o', r'jsonpath={.spec.selector.orchestration\.softcane\.io/build}') == 'v1'
    premature = dict(values, activeBuild='v2')
    install(premature, 'reject-premature-service-change', 'Promote through worker-rollout.sh first')
    os.environ['MAO_TEMPORAL_CLI_ADDRESS'] = temporal
    run(['bash', 'hack/worker-rollout.sh', 'promote', CONTEXT, NAMESPACE, 'v2'], 'promote-v2')
    values['activeBuild'] = 'v2'
    install(values, 'reconcile-v2-routing')
    removed = dict(values, workers={'v2': values['workers']['v2']})
    install(removed, 'reject-running-build-removal', 'still running')
    scaled = json.loads(json.dumps(values))
    scaled['workers']['v1']['replicas'] = 0
    install(scaled, 'reject-unverified-scale-down', 'Retire build v1')
    # The pre-promotion task remains served by the untouched v1 Pod.
    old_view = finish(provider1, old_url, old_member)
    api2 = 'http://'+forward('svc/mao-http', 8080)
    pod2 = read('get', 'pods', '-l', 'orchestration.softcane.io/build=v2', '-o', 'jsonpath={.items[0].metadata.name}')
    provider2 = 'https://'+forward('pod/'+pod2, 8443)
    new_url, new_member = task(api2, 'chart-new')
    new_view = finish(provider2, new_url, new_member)
    # Both task-owned sessions are deleted before uninstalling this disposable installation.
    run(['helm', 'uninstall', 'mao', '--kube-context', CONTEXT, '-n', NAMESPACE, '--wait', '--timeout', '180s'], 'uninstall')
    assert read('get', 'pvc', 'mao-data', '-o', 'jsonpath={.metadata.uid}') == pvc_uid
    assert read('get', 'deployments', '-l', 'app.kubernetes.io/instance=mao', '-o', 'name') == ''
    assert read('get', 'secret', 'mao-secrets', '-o', 'name') == 'secret/mao-secrets'
    assert read('get', 'configmap', 'mao-config', '-o', 'name') == 'configmap/mao-config'
    assert read('get', 'crd', 'workflowtemplates.orchestration.softcane.io', '-o', 'name')
    (OUT/'summary.json').write_text(json.dumps({'installed': True, 'upgrade_preserved_v1_pod': True,
        'image_reuse_rejected': True, 'storage_switch_rejected': True, 'unverified_scale_down_rejected': True, 'premature_promotion_rejected': True, 'running_build_removal_rejected': True,
        'old_task_completed_after_promotion': old_view['state'] == 'completed', 'new_task_completed': new_view['state'] == 'completed',
        'uninstall_retained_data_and_external_configuration': True, 'real_provider_calls': False}, indent=2))
    print('Helm installation, guarded upgrade, routing, two simulated tasks and retained-data uninstall passed.')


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
