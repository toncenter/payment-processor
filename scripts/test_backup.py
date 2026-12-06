import hashlib
import importlib.util
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('processor_backup', Path(__file__).with_name('backup.py'))
backup = importlib.util.module_from_spec(spec)
spec.loader.exec_module(backup)


class BackupTests(unittest.TestCase):
    def test_archive_is_published_only_after_successful_dump_and_validation(self):
        for failure in ('dump', 'empty', 'validate', None):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                old_mask = os.umask(0o077)
                self.addCleanup(os.umask, old_mask)
                (root / 'backups').mkdir()
                previous = root / 'backups/previous.dump'
                previous.write_bytes(b'previous backup')
                calls = []

                def run(args, **kwargs):
                    calls.append(args)
                    if 'pg_dump' in args:
                        kwargs['stdout'].write(b'' if failure == 'empty' else b'PGDMP-test')
                        if failure == 'dump':
                            raise subprocess.CalledProcessError(1, args)
                    else:
                        self.assertEqual(kwargs['stdin'].read(), b'PGDMP-test')
                        self.assertEqual(list((root / 'backups').glob('pp-*.dump')), [])
                        if failure == 'validate':
                            raise subprocess.CalledProcessError(1, args)

                with patch.object(backup, 'ROOT', root), patch.object(backup.subprocess, 'run', side_effect=run):
                    if failure:
                        with self.assertRaises((RuntimeError, subprocess.CalledProcessError)):
                            backup.backup()
                        self.assertEqual(list((root / 'backups').glob('pp-*')), [])
                    else:
                        archive = backup.backup()
                        self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
                        self.assertEqual(archive.read_bytes(), b'PGDMP-test')
                        self.assertEqual(archive.with_suffix('.dump.sha256').read_text(),
                                         hashlib.sha256(b'PGDMP-test').hexdigest() + '  ' + archive.name + '\n')
                        self.assertEqual(len(calls), 2)
                self.assertEqual(previous.read_bytes(), b'previous backup')
