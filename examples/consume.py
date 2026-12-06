#!/usr/bin/env python3
"""Ingest one unfiltered page into SQLite; rerun to continue from the saved cursor.

PP_URL defaults to http://127.0.0.1:6604. Set PP_CONSUMER_TOKEN_FILE to a host
file containing the bearer token. This stores an inbox, not a customer balance.
"""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import sys
import urllib.request


def consume(db, url, token):
    db.executescript('''
        CREATE TABLE IF NOT EXISTS cursor (id INTEGER PRIMARY KEY CHECK(id=1), seq INTEGER NOT NULL);
        INSERT OR IGNORE INTO cursor VALUES (1, 0);
        CREATE TABLE IF NOT EXISTS payments (tx_hash TEXT PRIMARY KEY, payload TEXT NOT NULL);
    ''')
    # Serialize consumers of this inbox and commit cursor + records together.
    with db:
        db.execute('BEGIN IMMEDIATE')
        after = db.execute('SELECT seq FROM cursor WHERE id=1').fetchone()[0]
        request = urllib.request.Request(
            url.rstrip('/') + f'/v1/payments?after={after}&limit=100',
            headers={'Authorization': 'Bearer ' + token})
        with urllib.request.urlopen(request, timeout=15) as response:
            page = json.load(response)
        inserted = 0
        for payment in page['payments']:
            added = db.execute('INSERT OR IGNORE INTO payments VALUES (?, ?)',
                               (payment['tx_hash'], json.dumps(payment))).rowcount
            if added:
                inserted += 1
                # For billing, apply DB effects here only for this new transaction.
                # External calls need an idempotency key or transactional outbox.
        db.execute('UPDATE cursor SET seq=? WHERE id=1', (page['next'],))
    return inserted


if __name__ == '__main__':
    os.umask(0o077)
    token = Path(os.environ['PP_CONSUMER_TOKEN_FILE']).read_text().strip()
    with closing(sqlite3.connect(sys.argv[1] if len(sys.argv) > 1 else 'payments.sqlite')) as db:
        print('New inbox records:', consume(db, os.getenv('PP_URL', 'http://127.0.0.1:6604'), token))
