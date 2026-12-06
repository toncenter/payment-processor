#!/usr/bin/env python3
"""Write and validate a local PostgreSQL archive; print its absolute path.

Schedule this separately for periodic backups. Copy completed archives off-host
with your own storage tooling. This command never prunes existing backups.
"""
from datetime import datetime, timezone
import fcntl
import hashlib
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ['docker', 'compose', '--env-file', '.env', '-f', 'compose.yaml']


def backup():
    os.umask(0o077)
    directory = ROOT / 'backups'
    directory.mkdir(mode=0o700, exist_ok=True)
    with (directory / '.backup.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
        archive = directory / f'pp-{stamp}-{os.getpid()}.dump'
        partial = archive.with_suffix('.dump.partial')
        checksum = archive.with_suffix('.dump.sha256')
        try:
            with partial.open('xb') as out:
                subprocess.run(COMPOSE + ['exec', '-T', 'db', 'pg_dump', '-U', 'pp',
                               '-d', 'pp', '--format=custom', '--no-owner', '--no-acl'],
                               cwd=ROOT, stdout=out, check=True)
                out.flush()
                os.fsync(out.fileno())
            if partial.stat().st_size == 0:
                raise RuntimeError('pg_dump produced an empty archive')
            with partial.open('rb') as source:
                subprocess.run(COMPOSE + ['exec', '-T', 'db', 'pg_restore', '--list'],
                               cwd=ROOT, stdin=source, stdout=subprocess.DEVNULL, check=True)
            digest = hashlib.sha256()
            with partial.open('rb') as source:
                for chunk in iter(lambda: source.read(1024 * 1024), b''):
                    digest.update(chunk)
            checksum.write_text(f'{digest.hexdigest()}  {archive.name}\n')
            partial.replace(archive)
        except BaseException:
            partial.unlink(missing_ok=True)
            checksum.unlink(missing_ok=True)
            raise
    return archive


if __name__ == '__main__':
    try:
        print(backup())
    except (OSError, RuntimeError, subprocess.CalledProcessError):
        sys.exit('Backup failed; no completed archive was created.')
