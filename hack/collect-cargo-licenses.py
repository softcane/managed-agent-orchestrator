#!/usr/bin/env python3
"""Collect a checksum-verified, conservative Cargo.lock notice inventory."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import re
import tarfile
import time
import subprocess
import uuid
import tomllib
from urllib.parse import urlsplit
import urllib.error
import urllib.request

NAMES = re.compile(r'^(license|licence|copying|notice|copyright|patents)(?:[._-].*)?$', re.I)
EXCLUDE = {'.go', '.rs', '.py', '.sh', '.json', '.toml', '.snap', '.ts', '.js'}


def download(url, path, checksum=None):
    if path.exists():
        data = path.read_bytes()
    else:
        for attempt in range(4):
            try:
                with urllib.request.urlopen(url, timeout=90) as response:
                    data = response.read()
                path.parent.mkdir(parents=True, exist_ok=True)
                pending = path.with_name(path.name + ".part-" + uuid.uuid4().hex)
                pending.write_bytes(data)
                pending.replace(path)
                break
            except (OSError, urllib.error.HTTPError):
                if attempt == 3:
                    raise
                time.sleep(2 ** attempt)
    actual = hashlib.sha256(data).hexdigest()
    if checksum and actual != checksum:
        raise ValueError('Dependency archive checksum mismatch: ' + path.name)
    return data, actual


def archive_files(data):
    result = {}
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        for member in archive.getmembers():
            if not member.isfile():
                continue
            parts = PurePosixPath(member.name).parts
            if '..' in parts or not parts or PurePosixPath(member.name).is_absolute():
                raise ValueError('Unsafe source archive path')
            relative = '/'.join(parts[1:])
            if relative:
                result[relative] = archive.extractfile(member).read()
    return result


def license_files(files):
    return {name: data for name, data in files.items()
            if NAMES.fullmatch(PurePosixPath(name).name) and PurePosixPath(name).suffix.lower() not in EXCLUDE and data.strip()}


def collect(package, output, cache):
    name, version, source = package['name'], package['version'], package['source']
    if not re.fullmatch(r'[A-Za-z0-9_-]+', name) or not re.fullmatch(r'[0-9][A-Za-z0-9.+-]*', version):
        raise ValueError('Invalid package identity')
    key = name + '-' + version
    if source.startswith('registry+'):
        url = f'https://static.crates.io/crates/{name}/{name}-{version}.crate'
        data, checksum = download(url, cache/(key+'.crate'), package['checksum'])
    elif source.startswith('git+'):
        parsed = urlsplit(source[4:])
        if parsed.hostname != 'github.com' or not re.fullmatch(r'[0-9a-f]{40}', parsed.fragment):
            raise ValueError('Unsupported Git dependency source: ' + name)
        repo = parsed.path.removeprefix('/').removesuffix('.git')
        url = f'https://codeload.github.com/{repo}/tar.gz/{parsed.fragment}'
        data, checksum = download(url, cache/(repo.replace('/','_')+'-'+parsed.fragment+'.tar.gz'))
    else:
        raise ValueError('Unsupported registry')
    files = archive_files(data)
    notices = license_files(files)
    manifests = []
    for path, content in files.items():
        if PurePosixPath(path).name == 'Cargo.toml':
            try:
                manifest = tomllib.loads(content.decode())
                if manifest.get('package', {}).get('name') == name:
                    manifests.append((path, manifest))
            except (ValueError, UnicodeDecodeError):
                continue
    expression = None
    if manifests:
        expression = manifests[0][1].get('package', {}).get('license')
        if isinstance(expression, dict):
            # Git workspaces inherit this metadata from their workspace root.
            expression = tomllib.loads(files.get('Cargo.toml',b'').decode()).get('workspace',{}).get('package',{}).get('license')
    notice_origin = url
    if not notices and manifests:
        manifest = manifests[0][1].get('package', {})
        repository = manifest.get('repository', '')
        if isinstance(repository, str):
            parsed = urlsplit(repository)
            if parsed.hostname in {'github.com', 'www.github.com'}:
                repo = '/'.join(parsed.path.strip('/').removesuffix('.git').split('/')[:2])
                vcs = json.loads(files.get('.cargo_vcs_info.json', b'{}'))
                revision = vcs.get('git', {}).get('sha1')
                if not revision:
                    candidates = [version, 'v'+version, name+'-'+version, name+'-v'+version]
                    refs = ['refs/tags/'+tag+suffix for tag in candidates for suffix in ['', '^{}']]
                    rows = subprocess.check_output(['git', 'ls-remote', 'https://github.com/'+repo+'.git', *refs], timeout=60).decode().splitlines()
                    matches = dict(line.split()[::-1] for line in rows)
                    for tag in candidates:
                        revision = matches.get('refs/tags/'+tag+'^{}', matches.get('refs/tags/'+tag))
                        if revision:
                            break
                if revision and re.fullmatch(r'[0-9a-f]{40}', revision):
                    notice_origin = f'https://codeload.github.com/{repo}/tar.gz/{revision}'
                    repository_data, _ = download(notice_origin, cache/(repo.replace('/','_')+'-'+revision+'.tar.gz'))
                    notices = {'source-repository/'+n: b for n,b in license_files(archive_files(repository_data)).items()}
    if not notices:
        raise ValueError('No license/notice files in pinned source: ' + key)
    destination = output/'dependencies'/key
    hashes = {}
    for path, content in notices.items():
        target = destination/path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
        hashes[path] = hashlib.sha256(content).hexdigest()
    # Preserve the exact published source for reciprocally licensed Rust crates.
    source_file = None
    if expression and any(x in expression for x in ['MPL-', 'LGPL-', 'GPL-', 'EUPL-', 'CDDL-']):
        source_file = 'sources/'+key+'.tar.gz'
        target = output/source_file
        target.parent.mkdir(parents=True,exist_ok=True)
        target.write_bytes(data)
    return {'name': name, 'version': version, 'source': source, 'archive_url': url,
            'archive_sha256': checksum, 'declared_license': expression,
            'notice_files': hashes, 'notice_origin': notice_origin, 'included_source': source_file}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lockfile', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--cache', type=Path, required=True)
    parser.add_argument('--only', type=Path, help='JSON list of [name, version] pairs to resolve')
    args = parser.parse_args()
    packages = [p for p in tomllib.loads(args.lockfile.read_text())['package'] if 'source' in p]
    if args.only:
        selected = {tuple(x) for x in json.loads(args.only.read_text())}
        packages = [p for p in packages if (p['name'],p['version']) in selected]
    args.output.mkdir(parents=True,exist_ok=True)
    results, errors = [], []
    with ThreadPoolExecutor(max_workers=12) as executor:
        futures = [(p, executor.submit(collect,p,args.output,args.cache)) for p in packages]
        for p, future in futures:
            try:
                results.append(future.result())
            except Exception as error:
                errors.append({'name': p['name'], 'version':p['version'], 'error':str(error)})
    report = {'scope':'Conservative superset: all external packages in the pinned upstream Cargo.lock, not a per-binary SBOM.',
              'lockfile_sha256':hashlib.sha256(args.lockfile.read_bytes()).hexdigest(),
              'packages':sorted(results,key=lambda p:(p['name'],p['version'])),'unresolved':errors}
    (args.output/'dependencies.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({'checked':len(results),'unresolved':len(errors)}))
    if errors:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
