#!/usr/bin/env python3
"""Render cargo-about output without embedding builder paths or private metadata."""
import argparse
import hashlib
import html
import json
from pathlib import Path
import shutil


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--about', type=Path, required=True)
    p.add_argument('--output', type=Path, required=True)
    p.add_argument('--supplemental', type=Path, action='append', default=[])
    p.add_argument('--crate-cache', type=Path, required=True)
    p.add_argument('--source-ref', required=True)
    a = p.parse_args()
    raw = json.loads(a.about.read_text())
    a.output.mkdir(parents=True, exist_ok=True)
    packages = {}
    for item in raw['crates']:
        c = item['package']
        packages[(c['name'], c['version'])] = {
            'name': c['name'], 'version': c['version'], 'selected_license': item['license'],
            'declared_license': c.get('license'), 'authors': c.get('authors', []),
            'repository': c.get('repository'), 'workspace': c.get('source') is None, 'license_sections': [], 'notice_provenance': []}
    sections, markup = [], ['<!doctype html><meta charset="utf-8"><title>Codex third-party notices</title>',
                           '<h1>Codex third-party notices</h1>',
                           '<p>This is a conservative Linux dependency inventory from the pinned upstream source. '
                           'It includes build-time and workspace dependencies, not only code linked into one executable.</p>']
    for index, row in enumerate(raw['licenses']):
        users = [(u['crate']['name'], u['crate']['version']) for u in row['used_by']]
        if not row['text'].strip():
            raise ValueError('Empty license text')
        sections.append({'id': row['id'], 'name': row['name'], 'sha256': hashlib.sha256(row['text'].encode()).hexdigest()})
        markup += ['<h2>'+html.escape(row['name'])+'</h2>', '<ul>']
        for key in users:
            if key not in packages:
                raise ValueError('License references an unknown crate')
            packages[key]['license_sections'].append(index)
            if row.get('source_path'):
                source_file = Path(row['source_path'])
                if not source_file.is_file():
                    raise ValueError('Selected license source file is missing')
                data = source_file.read_bytes()
                relative = 'selected-notices/'+key[0]+'-'+key[1]+'/'+str(index)+'.txt'
                target = a.output/relative
                target.parent.mkdir(parents=True,exist_ok=True)
                target.write_bytes(data)
                packages[key]['notice_provenance'].append({'material':relative,'sha256':hashlib.sha256(data).hexdigest()})
            markup.append('<li>'+html.escape(key[0]+' '+key[1])+'</li>')
        markup += ['</ul><pre>'+html.escape(row['text'])+'</pre>']
    source_archives = {}
    for directory in a.supplemental:
        report = json.loads((directory/'dependencies.json').read_text())
        for item in report['packages']:
            key = (item['name'], item['version'])
            if key not in packages:
                continue
            if item.get('included_source'):
                source_archives[key] = directory/item['included_source']
            folder = item['name']+'-'+item['version']
            source = directory/'dependencies'/folder
            destination = a.output/'dependency-notices'/folder
            for file in source.rglob('*'):
                if not file.is_file():
                    continue
                target = destination/file.relative_to(source)
                target.parent.mkdir(parents=True, exist_ok=True)
                if target.exists() and target.read_bytes() != file.read_bytes():
                    raise ValueError('Conflicting upstream license file: '+folder)
                shutil.copyfile(file, target)
            packages[key]['notice_provenance'].append({'source': item.get('notice_origin', item['archive_url']),
                                                       'archive_sha256': item['archive_sha256'],
                                                       'files': {'dependency-notices/'+folder+'/'+n:h for n,h in item['notice_files'].items()}})
    metadata_only = []
    for key, item in packages.items():
        if not item['license_sections']:
            raise ValueError('Crate has no resolved license: '+key[0])
        if item['workspace']:
            item['notice_provenance'].append({'source': a.source_ref, 'material': 'top-level LICENSE and NOTICE'})
        if not item['notice_provenance']:
            # Keep the publisher's declaration and author attribution intact.
            # Do not invent a copyright year or pretend a separate notice exists.
            metadata_only.append({'name': key[0], 'version': key[1], 'license': item['declared_license'],
                                  'authors': item['authors'], 'repository': item['repository']})
        expression = item['declared_license'] or ''
        if 'MPL-' in expression:
            archive = source_archives.get(key, a.crate_cache/(key[0]+'-'+key[1]+'.crate'))
            if not archive.exists():
                raise ValueError('Missing reciprocal-license source archive: '+key[0])
            target = a.output/'sources'/archive.name
            target.parent.mkdir(parents=True,exist_ok=True)
            shutil.copyfile(archive,target)
            item['source_archive'] = 'sources/'+archive.name
            item['source_sha256'] = hashlib.sha256(archive.read_bytes()).hexdigest()
    markup += ['<h2>Upstream package declarations without separate notice files</h2>',
               '<p>The following publisher declarations and author lists are preserved alongside the license terms above. '
               'No copyright holder or year has been invented.</p><pre>', html.escape(json.dumps(metadata_only,indent=2)), '</pre>']
    (a.output/'THIRD_PARTY_NOTICES.html').write_text('\n'.join(markup)+'\n')
    report = {'source': a.source_ref, 'scope': 'Conservative Linux workspace inventory; includes build-time dependencies.',
              'generator': 'cargo-about 0.9.3', 'workspace_version_normalization': 'Release source version normalized to the unchanged lockfile workspace version for audit only.',
              'license_sections': sections, 'packages': sorted(packages.values(),key=lambda x:(x['name'],x['version'])),
              'metadata_only': metadata_only, 'unresolved_license_expressions': []}
    (a.output/'dependencies.json').write_text(json.dumps(report,indent=2)+'\n')
    provenance_file = a.output / 'provenance.json'
    if provenance_file.exists():
        provenance = json.loads(provenance_file.read_text())
        provenance['files'] = {
            str(path.relative_to(a.output)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted(a.output.rglob('*'))
            if path.is_file() and path != provenance_file
        }
        provenance_file.write_text(json.dumps(provenance, indent=2) + '\n')
    print(json.dumps({'packages':len(packages),'license_texts':len(sections),'metadata_only_attributions':len(metadata_only)}))


if __name__ == '__main__':
    main()
