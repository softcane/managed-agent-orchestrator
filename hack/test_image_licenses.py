import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('image_licenses', Path(__file__).with_name('check-image-licenses.py'))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class ImageLicenseChecks(unittest.TestCase):
    def fixture(self, root):
        files = {
            'managed-agent-orchestrator/LICENSE': 'project license',
            'orchestrator/go/LICENSE': 'Go license', 'orchestrator/go/PATENTS': 'Go patents',
            'orchestrator/dependencies.csv': 'example.org/library,https://example.org/LICENSE,MIT\n',
            'orchestrator/dependencies/example.org/library/LICENSE': 'library notice',
            'orchestrator/build-info.json': json.dumps({'Deps':[{'Path':'example.org/library','Version':'v1.0.0'}]}),
            'os/packages.tsv': 'package\t1\tamd64\tpackage\t1\n',
            'os/copyright/package': 'package copyright',
            'os/sources/package.tar': 'source bytes',
        }
        digest = hashlib.sha256(b'source bytes').hexdigest()
        files['os/sources/package.dsc'] = f'Source: package\nVersion: 1\nChecksums-Sha256:\n {digest} 12 package.tar\n'
        for name, content in files.items():
            path = root/name; path.parent.mkdir(parents=True,exist_ok=True);path.write_text(content)

    def test_complete_component_inventory_is_accepted(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.fixture(root)
            self.assertEqual(module.check(root,'service')['debian_source_packages'],1)

    def test_missing_linked_dependency_notice_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.fixture(root)
            (root/'orchestrator/dependencies/example.org/library/LICENSE').unlink()
            with self.assertRaisesRegex(ValueError,'notice files missing'):
                module.check(root,'service')

    def test_modified_corresponding_source_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.fixture(root)
            (root/'os/sources/package.tar').write_text('tampered source')
            with self.assertRaisesRegex(ValueError,'checksum mismatch'):
                module.check(root,'service')

    def test_new_binary_dependency_cannot_silently_escape_inventory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);self.fixture(root)
            (root/'orchestrator/build-info.json').write_text(json.dumps({'Deps':[{'Path':'another.org/library'}]}))
            with self.assertRaisesRegex(ValueError,'missing from license report'):
                module.check(root,'service')

    def test_native_provider_notice_tampering_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.fixture(root)
            (root/'orchestrator').rename(root/'mao-workspace')
            native = root/'codex/native'
            native.mkdir(parents=True)
            (native/'LICENSE').write_text('changed notice')
            (root/'codex/provenance.json').write_text(json.dumps({
                'files': {'native/LICENSE': hashlib.sha256(b'original notice').hexdigest()}}))
            with self.assertRaisesRegex(ValueError, 'Provider notice checksum mismatch'):
                module.check(root, 'openai')

    def test_missing_installed_package_source_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.fixture(root)
            (root/'os/packages.tsv').write_text('package\t2\tamd64\tpackage\t2\n')
            with self.assertRaisesRegex(ValueError, 'Installed Debian sources missing'):
                module.check(root, 'service')
