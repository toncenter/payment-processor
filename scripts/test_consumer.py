import importlib.util
import io
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('consumer', Path(__file__).resolve().parents[1] / 'examples/consume.py')
consumer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(consumer)


class ConsumerTests(unittest.TestCase):
    def test_replay_and_partial_failure_keep_inbox_and_cursor_consistent(self):
        with closing(sqlite3.connect(':memory:')) as db:
            def poll(page):
                with patch.object(consumer.urllib.request, 'urlopen', return_value=io.BytesIO(json.dumps(page).encode())):
                    return consumer.consume(db, 'http://processor', 'test-token')

            self.assertEqual(poll({'payments': [{'tx_hash': 'first', 'seq': 1}], 'next': 1}), 1)
            # Replayed transaction after processor recovery has a new feed position.
            self.assertEqual(poll({'payments': [{'tx_hash': 'first', 'seq': 1000001}], 'next': 1000001}), 0)
            with self.assertRaises(KeyError):
                poll({'payments': [{'tx_hash': 'second', 'seq': 1000002}, {'seq': 1000003}], 'next': 1000003})
            self.assertEqual(db.execute('SELECT COUNT(*) FROM payments').fetchone()[0], 1)
            self.assertEqual(db.execute('SELECT seq FROM cursor').fetchone()[0], 1000001)
            self.assertEqual(poll({'payments': [{'tx_hash': 'second', 'seq': 1000002}], 'next': 1000002}), 1)
            self.assertEqual(poll({'payments': [], 'next': 1000002}), 0)
