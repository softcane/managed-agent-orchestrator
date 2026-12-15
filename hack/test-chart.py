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
        return {'activeBuild': 'v1', 'workers': {'v1': {'image': 'worker:v1'}}}

    def test_builds_have_distinct_deployments_and_shared_retained_storage(self):
        values = self.values()
        values['workers']['v2'] = {'image': 'worker:v2'}
        result = render(values, upgrade=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        docs = documents(result.stdout)
        deployments = [d for d in docs if d['kind'] == 'Deployment']
        self.assertEqual({d['metadata']['name'] for d in deployments}, {'mao-v1', 'mao-v2'})
        for d in deployments:
            spec = d['spec']['template']['spec']
            self.assertTrue(spec['securityContext']['runAsNonRoot'])
            self.assertEqual(spec['serviceAccountName'], 'managed-agent-orchestrator')
            c = spec['containers'][0]
            self.assertIn('--temporal-build=$(MAO_BUILD)', c['args'])
            self.assertIn('--namespace=$(MAO_NAMESPACE)', c['args'])
            self.assertEqual(c['readinessProbe']['httpGet']['path'], '/readyz')
            self.assertEqual(next(v for v in spec['volumes'] if v['name'] == 'data')
                             ['persistentVolumeClaim']['claimName'], 'mao-data')
        service = next(d for d in docs if d['kind'] == 'Service')
        self.assertEqual(service['spec']['type'], 'ClusterIP')
        self.assertEqual(service['spec']['selector']['orchestration.softcane.io/build'], 'v1')
        pvc = next(d for d in docs if d['kind'] == 'PersistentVolumeClaim')
        self.assertEqual(pvc['metadata']['annotations']['helm.sh/resource-policy'], 'keep')
        role = next(d for d in docs if d['kind'] == 'Role')
        expected = documents((ROOT / 'config/rbac/role.yaml').read_text())[0]
        self.assertEqual(role['rules'], expected['rules'], 'Chart RBAC drifted from runtime permissions')
        self.assertFalse(any(d['kind'] in {'Secret', 'CustomResourceDefinition'} for d in docs))

    def test_fresh_install_cannot_race_multiple_worker_builds(self):
        values = self.values()
        values['workers']['v2'] = {'image': 'worker:v2'}
        self.assertNotEqual(render(values).returncode, 0)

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
        cases = [{}, {'activeBuild': 'missing', 'workers': {'v1': {'image': 'worker:v1'}}}]
        for override in [{'replicas': 0}, {'extraEnv': [{'name': 'MAO_BUILD', 'value': 'other'}]},
                         {'extraVolumes': [{'name': 'data', 'emptyDir': {}}]},
                         {'sidecars': [{'name': 'orchestrator', 'image': 'other:v1'}]}]:
            values = self.values()
            values['workers']['v1'].update(override)
            cases.append(values)
        for values in cases:
            with self.subTest(values=values):
                self.assertNotEqual(render(values).returncode, 0)


if __name__ == '__main__':
    unittest.main()
