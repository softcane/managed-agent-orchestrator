import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('release_version', Path(__file__).with_name('release-version.py'))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class ReleaseVersionTest(unittest.TestCase):
    def test_release_and_prerelease_tags_map_to_oci_chart_versions(self):
        for tag, expected in [('v0.1.0-alpha.1', '0.1.0-alpha.1'), ('1.2.3', '1.2.3'), ('v1.2.3-1a.0', '1.2.3-1a.0')]:
            self.assertEqual(module.version(tag), expected)

    def test_malformed_tags_are_rejected_before_publication(self):
        for tag in ['v01.2.3', 'v1.2', 'v1.2.3-', 'v1.2.3-..', 'v1.2.3-alpha.01', 'v1.2.3+build', 'v1.2.3;exit', 'v1.2.3\n']:
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                module.version(tag)
