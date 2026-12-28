#!/usr/bin/env bash
# Build reviewable local artifacts. Never creates tags, releases or remote packages.
set -euo pipefail
[[ $# == 2 ]] || { echo "Usage: $0 VERSION EMPTY_OUTPUT_DIRECTORY" >&2; exit 1; }
root=$(cd "$(dirname "$0")/.." && pwd)
version=$(python3 "$root/hack/release-version.py" "$1")
mkdir -p "$2"
output=$(cd "$2" && pwd)
[[ -z $(ls -A "$output") ]] || { echo 'Use an empty output directory.' >&2; exit 1; }
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cp -R "$root/charts/managed-agent-orchestrator" "$scratch/chart"
helm package "$scratch/chart" --version "$version" --app-version "$version" --destination "$output"
python3 - "$root" "$output" "$version" <<'PY'
import hashlib
import io
import re
import posixpath
from urllib.parse import quote
from pathlib import Path
import subprocess
import sys
import tarfile

root, output = map(Path, sys.argv[1:3])
version = sys.argv[3]
# A bounded installation bundle: no .env, private evidence, source snapshots or caches.
paths = ['LICENSE', 'third_party/README.md', 'docs/image-licenses.md', 'go.mod', 'api/openapi.yaml', 'config/crd/bases',
         'docs/recovery.md', 'config/research/catalog.yaml', 'config/research/task.json',
         'config/first-task/catalog.yaml', 'config/first-task/providers.json',
         'config/first-task/render.sh', 'config/first-task/task.json',
         'docs/mixed-provider-quickstart.md', 'config/mixed-provider/catalog.yaml',
         'config/mixed-provider/providers.json', 'config/mixed-provider/render.sh',
         'config/mixed-provider/workflow.yaml', 'config/mixed-provider/task.json',
         'config/mixed-provider/fixture/README.md', 'config/mixed-provider/fixture/data.csv',
         'config/mixed-provider/fixture/check.sh',
         'config/dependencies', 'config/rbac', 'config/install.yaml', 'config/deploy',
         'docs/helm-installation.md', 'docs/deployment.md', 'docs/external-worker.md', 'docs/releasing.md',
         'docs/developer-onboarding.md', 'docs/first-task.md', 'docs/assets',
         'docs/running.md', 'docs/http-api.md', 'docs/durable-running.md',
         'config/workspace/README.md',
         'hack/install-controllers.sh', 'hack/deploy.sh', 'hack/preflight.sh']
source = subprocess.check_output(['git', '-C', str(root), 'rev-parse', 'HEAD']).decode().strip()
files = sorted({child for name in paths for child in ([root/name] if (root/name).is_file() else (root/name).rglob('*')) if child.is_file()})
included = {str(p.relative_to(root)) for p in files}
def bundle_text(path):
    text = path.read_text()
    def link(match):
        target = match[1]
        if '://' in target or target.startswith(('#', 'mailto:')):
            return match[0]
        filename, separator, anchor = target.partition('#')
        relative = posixpath.normpath(str(path.parent.relative_to(root)) + '/' + filename)
        if relative in included or any(p.startswith(relative.rstrip('/') + '/') for p in included):
            return match[0]
        kind = 'tree' if (root/relative).is_dir() else 'blob'
        url = f'https://github.com/softcane/managed-agent-orchestrator/{kind}/{source}/' + quote(relative, safe='/')
        return '](' + url + (separator + anchor if separator else '') + ')'
    return re.sub(r'\]\(([^ )]+)\)', link, text).encode()
archive = output / f'managed-agent-orchestrator-{version}-install.tar.gz'
with tarfile.open(archive, 'w:gz') as tar:
    readme = ("# Installation bundle\n\nStart with [Helm installation](docs/helm-installation.md). "
              "Use the matching chart .tgz shipped alongside this archive, or its published OCI version.\n\n"
              "The [first task walkthrough](docs/first-task.md) uses the files in [config/first-task](config/first-task).\n\n"
              "For OpenAI and Claude together, see the [mixed-provider quickstart](docs/mixed-provider-quickstart.md).\n\n"
              "This is not a source checkout. For development, local image builds and full source references, "
              "clone https://github.com/softcane/managed-agent-orchestrator at the commit in SOURCE.txt "
              "shipped with this bundle. Build and test commands also require that source checkout.\n").encode()
    entry = tarfile.TarInfo(f'managed-agent-orchestrator-{version}/README.md')
    entry.size = len(readme)
    entry.mode = 0o644
    tar.addfile(entry, io.BytesIO(readme))
    for name in paths:
        path = root / name
        if not path.exists():
            raise SystemExit('Missing installation input: ' + name)
        for child in ([path] if path.is_file() else sorted(path.rglob('*'))):
            if child.is_symlink():
                raise SystemExit('Unexpected installation symlink: ' + str(child))
            if child.is_file():
                name = f'managed-agent-orchestrator-{version}/'+str(child.relative_to(root))
                if child.suffix == '.md':
                    data = bundle_text(child)
                    entry = tar.gettarinfo(str(child), arcname=name)
                    entry.size = len(data)
                    tar.addfile(entry, io.BytesIO(data))
                else:
                    tar.add(child, arcname=name, recursive=False)
dirty = subprocess.check_output(['git', '-C', str(root), 'status', '--porcelain']).decode().strip()
(output / 'SOURCE.txt').write_text(f'version={version}\ncommit={source}\nworking_tree_dirty={str(bool(dirty)).lower()}\n')
files = sorted(p for p in output.iterdir() if p.is_file())
(output / 'SHA256SUMS').write_text(''.join(f'{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n' for p in files))
PY
printf 'Release artifacts prepared in %s\n' "$output"
