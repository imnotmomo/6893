"""Offline receiver-side behavior. No real cluster or network required."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import app


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.good = self.root / 'good'
        self.good.mkdir()
        self.manifest = self.good / 'mirror_manifest.json'
        self.manifest.write_text(json.dumps({'files': {'study/x': 'abc'}}))

    def test_pin(self):
        pointer = self.root / 'current'
        pointer.symlink_to(self.good)
        self.assertEqual(app.resolve_web_release(pointer)['study_dir'], self.good / 'study')

    def test_no_release(self):
        with self.assertRaises(FileNotFoundError):
            app.load_web_dashboard(self.root / 'missing')

    def test_last_good_when_missing(self):
        with patch.object(app, 'load_dashboard', return_value={'mode': 'integrated'}):
            release, _, notice = app.load_web_dashboard(self.root / 'missing', last_good=self.good)
        self.assertEqual(release['root'], self.good)
        self.assertTrue(notice)

    def test_reject_unverified_fallback(self):
        with patch.object(app, 'load_dashboard', return_value={'mode': 'primary'}):
            with self.assertRaises(ValueError):
                app.load_web_dashboard(self.root / 'missing', last_good=self.good)

    def test_health_only(self):
        first = app.resolve_web_release(self.good)
        self.manifest.write_text(json.dumps({'files': {'study/x': 'abc', 'health.json': 'new'}}))
        second = app.resolve_web_release(self.good)
        self.assertEqual(first['content_fingerprint'], second['content_fingerprint'])
        self.assertNotEqual(first['manifest_sha256'], second['manifest_sha256'])

    def test_path_escape(self):
        (self.good / 'study').symlink_to(self.root)
        with self.assertRaises(ValueError):
            app.resolve_web_release(self.good)


if __name__ == '__main__':
    unittest.main()
