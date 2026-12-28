#!/usr/bin/env python3
"""Check chart contracts without a cluster. Requires Helm and yq v4."""
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / 'charts/managed-agent-orchestrator'


def render(values, upgrade=False):
    with tempfile.NamedTemporaryFile(mode='w', suffix='.json') as f:
        json.dump(values, f)
        f.flush()
        return subprocess.run(['helm', 'template', 'mao', str(CHART), '--kube-version', '1.35.0',
                               '-n', 'chart-test', '-f', f.name] + (['--is-upgrade'] if upgrade else []), capture_output=True, text=True)


def documents(raw):
    output = subprocess.check_output(['yq', '-o=json', '-I=0', '.'], input=raw.encode())
    return [json.loads(line) for line in output.splitlines() if line.strip()]


class ChartContract(unittest.TestCase):
    def values(self):
        return {'worker': {'build': 'v1', 'image': 'worker:v1'}}

    def test_single_build_serves_http_and_uses_retained_storage(self):
        result = render(self.values())
        self.assertEqual(result.returncode, 0, result.stderr)
        docs = documents(result.stdout)
        deployment, = [d for d in docs if d['kind'] == 'Deployment']
        self.assertEqual(deployment['metadata']['name'], 'mao-v1')
        self.assertEqual(deployment['spec']['replicas'], 1)
        pod = deployment['spec']['template']
        spec = pod['spec']
        self.assertTrue(spec['securityContext']['runAsNonRoot'])
        self.assertEqual(spec['serviceAccountName'], 'managed-agent-orchestrator')
        c = spec['containers'][0]
        self.assertEqual(c['image'], 'worker:v1')
        self.assertIn('--temporal-build=$(MAO_BUILD)', c['args'])
        self.assertIn('--namespace=$(MAO_NAMESPACE)', c['args'])
        self.assertNotIn('--enable-sandbox', c['args'])
        self.assertEqual(c['readinessProbe']['httpGet']['path'], '/readyz')
        self.assertEqual(next(v for v in spec['volumes'] if v['name'] == 'data')
                         ['persistentVolumeClaim']['claimName'], 'mao-data')
        service = next(d for d in docs if d['kind'] == 'Service')
        self.assertEqual(service['spec']['type'], 'ClusterIP')
        self.assertEqual(service['spec']['selector']['orchestration.softcane.io/build'], 'v1')
        self.assertEqual(service['spec']['selector'], pod['metadata']['labels'])
        pvc = next(d for d in docs if d['kind'] == 'PersistentVolumeClaim')
        self.assertEqual(pvc['metadata']['annotations']['helm.sh/resource-policy'], 'keep')
        role, = [d for d in docs if d['kind'] == 'Role']
        binding, = [d for d in docs if d['kind'] == 'RoleBinding']
        expected = documents((ROOT / 'config/rbac/role.yaml').read_text())[0]
        self.assertEqual(role['rules'], expected['rules'], 'Chart RBAC drifted from runtime permissions')
        self.assertEqual(binding['roleRef']['name'], role['metadata']['name'])
        self.assertEqual(binding['roleRef']['kind'], 'Role')
        self.assertEqual(binding['subjects'], [{'kind': 'ServiceAccount', 'name': spec['serviceAccountName'],
                                                'namespace': 'chart-test'}])
        self.assertFalse(any(d['kind'] in {'ClusterRole', 'ClusterRoleBinding'} for d in docs))
        self.assertEqual(role['rules'], [{'apiGroups': ['orchestration.softcane.io'],
                                          'resources': ['profiles', 'workflowtemplates'], 'verbs': ['get']}])
        self.assertFalse(any(d['kind'] in {'Secret', 'CustomResourceDefinition'} for d in docs))

    def test_managed_sandbox_grants_only_the_optional_role(self):
        values = self.values()
        values['sandbox'] = {'enabled': True}
        result = render(values)
        self.assertEqual(result.returncode, 0, result.stderr)
        docs = documents(result.stdout)
        deployment = next(doc for doc in docs if doc['kind'] == 'Deployment')
        self.assertIn('--enable-sandbox', deployment['spec']['template']['spec']['containers'][0]['args'])
        roles = {doc['metadata']['name']: doc['rules'] for doc in docs if doc['kind'] == 'Role'}
        for filename in ['role.yaml', 'sandbox.yaml']:
            expected = documents((ROOT / 'config/rbac' / filename).read_text())[0]
            self.assertEqual(roles[expected['metadata']['name']], expected['rules'])
        self.assertEqual({doc['roleRef']['name'] for doc in docs if doc['kind'] == 'RoleBinding'}, set(roles))

    def test_external_worker_flag_does_not_grant_sandbox_access(self):
        values = self.values()
        url = 'https://worker.example/research'
        values['worker']['externalWorkerURL'] = url
        result = render(values)
        self.assertEqual(result.returncode, 0, result.stderr)
        docs = documents(result.stdout)
        deployment = next(doc for doc in docs if doc['kind'] == 'Deployment')
        args = deployment['spec']['template']['spec']['containers'][0]['args']
        self.assertIn(f'--external-worker-url={url}', args)
        self.assertNotIn('--enable-sandbox', args)
        self.assertFalse(any(doc['metadata']['name'] == 'managed-agent-orchestrator-sandbox' for doc in docs))

    def test_upgrade_requires_fresh_installation(self):
        result = render(self.values(), upgrade=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('requires a fresh installation', result.stderr)

    def test_existing_storage_is_referenced_without_creating_a_claim(self):
        values = self.values()
        values['storage'] = {'existingClaim': 'existing-data'}
        result = render(values)
        self.assertEqual(result.returncode, 0, result.stderr)
        docs = documents(result.stdout)
        self.assertFalse(any(d['kind'] == 'PersistentVolumeClaim' for d in docs))
        deployment = next(d for d in docs if d['kind'] == 'Deployment')
        self.assertEqual(next(v for v in deployment['spec']['template']['spec']['volumes']
                              if v['name'] == 'data')['persistentVolumeClaim']['claimName'], 'existing-data')

    def test_invalid_identity_and_reserved_overrides_are_rejected(self):
        cases = [{}, {'worker': {'image': 'worker:v1'}}]
        for override in [{'build': 'INVALID'}, {'replicas': 0}, {'extraEnv': [{'name': 'MAO_BUILD', 'value': 'other'}]},
                         {'externalWorkerURL': 'https://secret@worker.example'},
                         {'extraVolumes': [{'name': 'data', 'emptyDir': {}}]},
                         {'sidecars': [{'name': 'orchestrator', 'image': 'other:v1'}]}]:
            values = self.values()
            values['worker'].update(override)
            cases.append(values)
        for values in cases:
            with self.subTest(values=values):
                self.assertNotEqual(render(values).returncode, 0)


if __name__ == '__main__':
    unittest.main()
