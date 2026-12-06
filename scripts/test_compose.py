import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


@unittest.skipUnless(shutil.which('docker'), 'Docker CLI with Compose is required')
class ComposeTests(unittest.TestCase):
    def test_standalone_and_existing_install_configurations(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            shutil.copyfile(ROOT / 'compose.yaml', root / 'compose.yaml')
            example = (ROOT / '.env.example').read_text()
            env = {k: v for k, v in os.environ.items() if not k.startswith(('PP_', 'COMPOSE_'))}
            command = ['docker', 'compose', '--project-directory', directory, '--env-file', str(root / '.env'),
                       '-f', str(root / 'compose.yaml'), 'config', '--format', 'json']
            for shared in (False, True):
                with self.subTest(shared=shared):
                    settings = example
                    if shared:
                        settings = settings.replace('PP_CONSUMER_NETWORK=ton-payment-processor-consumers',
                                                    'PP_CONSUMER_NETWORK=existing-consumer-network')
                        settings = settings.replace('PP_CONSUMER_NETWORK_EXTERNAL=false', 'PP_CONSUMER_NETWORK_EXTERNAL=true')
                        settings = settings.replace('PP_NETWORK=testnet', 'PP_NETWORK=mainnet')
                        settings = settings.replace('PP_SEED_FILE=/run/secrets/seed', 'PP_SEED=inline-test-seed')
                        settings += '\nPP_SWEEP_MIN_BALANCE_NANO=200000000\n'
                    (root / '.env').write_text(settings)
                    result = subprocess.run(command, capture_output=True, text=True, check=True, env=env)
                    config = json.loads(result.stdout)
                    self.assertEqual(set(config['services']), {'app', 'db'})
                    self.assertEqual(config['volumes']['database']['name'], 'ton-payment-processor_database')
                    self.assertNotIn('ports', config['services']['db'])
                    app = config['services']['app']
                    self.assertEqual({p['host_ip'] for p in app['ports']}, {'127.0.0.1'})
                    self.assertEqual(app['environment']['PP_SENDING_ENABLED'], 'false')
                    if shared:
                        self.assertTrue(config['networks']['consumers']['external'])
                        self.assertEqual(app['environment']['PP_NETWORK'], 'mainnet')
                        self.assertEqual(app['environment']['PP_SWEEP_MIN_BALANCE_NANO'], '200000000')
                        self.assertNotIn('PP_SEED_FILE', app['environment'])
                    else:
                        self.assertFalse(config['networks']['consumers'].get('external', False))
                        self.assertEqual(app['environment']['PP_SEED_FILE'], '/run/secrets/seed')
            (root / '.env').write_text(example.replace('PP_NETWORK=testnet', ''))
            self.assertNotEqual(subprocess.run(command, capture_output=True, env=env).returncode, 0)
