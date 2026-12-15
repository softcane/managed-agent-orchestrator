#!/usr/bin/env python3
"""Validate an exported /licenses tree without running the image's programs."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import re
from html.parser import HTMLParser


class LicenseTextParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.current = None
    def handle_starttag(self, tag, attrs):
        if tag == 'pre': self.current = []
    def handle_endtag(self, tag):
        if tag == 'pre' and self.current is not None:
            self.parts.append(''.join(self.current)); self.current = None
    def handle_data(self, data):
        if self.current is not None: self.current.append(data)


def require_file(path):
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError('Missing license material: ' + str(path))


def check(root, provider):
    require_file(root / 'managed-agent-orchestrator/LICENSE')
    component = root / ('orchestrator' if provider == 'service' else 'mao-workspace')
    require_file(component / 'dependencies.csv')
    require_file(component / 'go/LICENSE')
    require_file(component / 'go/PATENTS')
    info = json.loads((component / 'build-info.json').read_text())
    rows = list(csv.reader((component / 'dependencies.csv').read_text().splitlines()))
    names = {row[0] for row in rows if len(row) == 3}
    for module in info.get('Deps', []):
        name = module['Path']
        if not any(lib == name or lib.startswith(name + '/') for lib in names):
            raise ValueError('Go binary dependency missing from license report: ' + name)
    for name in names:
        directory = component / 'dependencies' / name
        if not directory.is_dir() or not any(p.is_file() for p in directory.rglob('*')):
            raise ValueError('Go library notice files missing: ' + name)
    packages = list(csv.reader((root / 'os/packages.tsv').read_text().splitlines(), delimiter='\t'))
    expected_sources = {(row[3], row[4]) for row in packages}
    for row in packages:
        require_file(root / 'os/copyright' / row[0].split(':')[0])
    found = set()
    for dsc in (root / 'os/sources').glob('*.dsc'):
        text = dsc.read_text()
        source = re.search(r'^Source: (.+)$', text, re.M)
        version = re.search(r'^Version: (.+)$', text, re.M)
        hashes = re.search(r'^Checksums-Sha256:\n((?:[ \t].+\n)+)', text, re.M)
        if not (source and version and hashes):
            raise ValueError('Incomplete Debian source descriptor: ' + dsc.name)
        found.add((source[1], version[1]))
        for line in hashes[1].splitlines():
            digest, size, name = line.split()
            if Path(name).name != name:
                raise ValueError('Invalid source archive path')
            archive = dsc.parent / name
            require_file(archive)
            if archive.stat().st_size != int(size) or hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
                raise ValueError('Debian source checksum mismatch: ' + name)
    if not expected_sources.issubset(found):
        raise ValueError('Installed Debian sources missing: ' + repr(sorted(expected_sources - found)))
    if provider in ('openai', 'anthropic'):
        directory = root / ('codex' if provider == 'openai' else 'anthropic-cli')
        provenance = json.loads((directory / 'provenance.json').read_text())
        for name, digest in provenance['files'].items():
            if hashlib.sha256((directory / name).read_bytes()).hexdigest() != digest:
                raise ValueError('Provider notice checksum mismatch: ' + name)
    if provider == 'openai':
        for name in ['LICENSE', 'NOTICE', 'dependencies.json', 'THIRD_PARTY_NOTICES.html', 'BINARY_SHA256']:
            require_file(root / 'codex' / name)
        inventory = json.loads((root / 'codex/dependencies.json').read_text())
        if inventory['unresolved_license_expressions']:
            raise ValueError('Unresolved Rust license expressions')
        sections = inventory['license_sections']
        parser = LicenseTextParser()
        parser.feed((root/'codex/THIRD_PARTY_NOTICES.html').read_bytes().decode())
        if len(parser.parts) < len(sections):
            raise ValueError('Rust license texts missing from readable notices')
        for section, text in zip(sections, parser.parts):
            if hashlib.sha256(text.encode()).hexdigest() != section['sha256']:
                raise ValueError('Rust license text checksum mismatch')
        for package in inventory['packages']:
            if not package['license_sections'] or any(i < 0 or i >= len(sections) for i in package['license_sections']):
                raise ValueError('Rust package missing license text')
            for provenance in package['notice_provenance']:
                checks = provenance.get('files', {})
                if 'sha256' in provenance:
                    checks = dict(checks, **{provenance['material']: provenance['sha256']})
                for name, digest in checks.items():
                    if hashlib.sha256((root/'codex'/name).read_bytes()).hexdigest() != digest:
                        raise ValueError('Upstream notice checksum mismatch')
            if package.get('source_archive'):
                archive = root / 'codex' / package['source_archive']
                if hashlib.sha256(archive.read_bytes()).hexdigest() != package['source_sha256']:
                    raise ValueError('Rust source archive checksum mismatch')
    if provider == 'anthropic':
        for name in ['LICENSE', 'LICENSE-MIT', 'dependencies.csv', 'binary-build-info.json']:
            require_file(root / 'anthropic-cli' / name)
        info = json.loads((root / 'anthropic-cli/binary-build-info.json').read_text())
        expected = json.loads((root / 'anthropic-cli/upstream-build-info.json').read_text())
        expected_versions = {m['Path']:m['Version'] for m in expected.get('Deps', [])}
        for dep in info.get('Deps', []):
            if expected_versions.get(dep['Path']) != dep['Version']:
                raise ValueError('Anthropic dependency version changed without a notice refresh')
        rows = list(csv.reader((root / 'anthropic-cli/dependencies.csv').read_text().splitlines()))
        libraries = {row[0] for row in rows if len(row) == 3}
        for module in info.get('Deps', []):
            if not any(lib == module['Path'] or lib.startswith(module['Path']+'/') for lib in libraries):
                raise ValueError('Anthropic binary dependency missing a license: '+module['Path'])
        for library in libraries:
            directory = root / 'anthropic-cli/dependencies' / library
            if not directory.is_dir() or not any(p.is_file() for p in directory.rglob('*')):
                raise ValueError('Anthropic dependency notice missing: '+library)
    return {'go_libraries': len(names), 'debian_binary_packages': len(packages), 'debian_source_packages': len(expected_sources)}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--provider', choices=['service', 'openai', 'anthropic'], required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(check(args.directory, args.provider), sort_keys=True))
    except (ValueError, KeyError, OSError) as error:
        parser.exit(1, str(error) + '\n')
