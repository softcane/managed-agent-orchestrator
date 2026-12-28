#!/usr/bin/env python3
"""Validate local release archive contents and recorded checksums."""
import hashlib
from pathlib import Path, PurePosixPath
import sys
import re
import posixpath
import tarfile

root = Path(sys.argv[1])
for line in (root / 'SHA256SUMS').read_text().splitlines():
    expected, name = line.split(None, 1)
    path = root / name.strip()
    if path.parent != root or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
        raise SystemExit('Release checksum mismatch')
charts = list(root.glob('managed-agent-orchestrator-*.tgz'))
installs = list(root.glob('*-install.tar.gz'))
if len(charts) != 1 or len(installs) != 1:
    raise SystemExit('Expected one chart and one installation archive')
for archive in charts + installs:
    with tarfile.open(archive) as tar:
        names = []
        for member in tar.getmembers():
            path = PurePosixPath(member.name)
            if path.is_absolute() or '..' in path.parts or member.issym() or member.islnk():
                raise SystemExit('Unsafe archive entry')
            if any(part in {'.private', '.git', '__pycache__', 'examples', 'experiments', 'exp', 'evidence', 'agentcomparison'} or part.startswith('.env') for part in path.parts):
                raise SystemExit('Private file in release archive')
            names.append(member.name)
        required = ('/Chart.yaml', '/values.schema.json', '/templates/deployments.yaml') if archive in charts else (
            '/config/dependencies/controllers.json', '/hack/install-controllers.sh', '/docs/helm-installation.md',
            '/docs/external-worker.md', '/config/rbac/sandbox.yaml',
            '/docs/recovery.md', '/config/research/catalog.yaml', '/config/research/task.json',
            '/config/first-task/catalog.yaml', '/config/first-task/providers.json',
            '/config/first-task/task.json', '/config/first-task/render.sh',
            '/docs/mixed-provider-quickstart.md', '/config/mixed-provider/catalog.yaml',
            '/config/mixed-provider/providers.json', '/config/mixed-provider/render.sh',
            '/config/mixed-provider/workflow.yaml', '/config/mixed-provider/task.json',
            '/config/mixed-provider/fixture/README.md', '/config/mixed-provider/fixture/data.csv',
            '/config/mixed-provider/fixture/check.sh',
            '/config/crd/bases/orchestration.softcane.io_profiles.yaml',
            '/config/crd/bases/orchestration.softcane.io_workflowtemplates.yaml')
        if archive in installs:
            expected_crds = {'orchestration.softcane.io_profiles.yaml', 'orchestration.softcane.io_workflowtemplates.yaml'}
            bundled_crds = {PurePosixPath(name).name for name in names if '/config/crd/bases/' in name}
            if bundled_crds != expected_crds:
                raise SystemExit('Installation bundle must contain exactly the Profile and WorkflowTemplate CRDs')
        for member in tar.getmembers():
            if member.isfile() and member.name.endswith('.md'):
                text = tar.extractfile(member).read().decode()
                for target in re.findall(r'\]\(([^ )]+)\)', text):
                    if '://' in target or target.startswith(('#', 'mailto:')):
                        continue
                    relative = posixpath.normpath(posixpath.dirname(member.name) + '/' + target.split('#', 1)[0])
                    if relative not in names and not any(name.startswith(relative.rstrip('/') + '/') for name in names):
                        raise SystemExit('Broken packaged documentation link: ' + relative)
        for suffix in required:
            if not any(name.endswith(suffix) for name in names):
                raise SystemExit('Missing installation asset: ' + suffix)
print('Release checksums and installation contents verified.')
