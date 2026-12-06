import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("processor_deploy", Path(__file__).with_name("deploy.py"))
deploy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deploy)
SHA = "a" * 40


class DeployTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / ".deploy").mkdir()
        self.config = self.root / ".env"
        self.original = "PP_APP_IMAGE=old\nPP_SOURCE_COMMIT=old\nPP_SENDING_ENABLED=false\n# keep\nOTHER='unchanged value'\n"
        self.config.write_text(self.original)
        self.config.chmod(0o600)
        self.calls = []
        self.failure = None
        self.settings = {
            "PP_NETWORK": "testnet", "PP_COLD_WALLET_ADDRESS": "test-cold",
            "PP_WEBHOOKS_API_URL": "https://webhooks.invalid", "PP_INDEXER_API_URL": "https://indexer.invalid",
            "PP_SUBSCRIPTION_ID": "test", "PP_SENDING_ENABLED": "false",
            **{k + "_FILE": "/run/secrets/test" for k in (
                "PP_DATABASE_URL", "PP_SEED", "PP_WEBHOOKS_API_TOKEN", "PP_INDEXER_API_KEY",
                "PP_SUBSCRIPTION_SECRET", "PP_CONSUMER_TOKEN")},
        }
        self.addCleanup(patch.stopall)
        patch.object(deploy, "ROOT", self.root).start()
        patch.object(deploy, "run", side_effect=self.fake_run).start()
        patch.object(deploy, "wait_for_ready", return_value={"is_synced": True}).start()

    def fake_run(self, *args, **kwargs):
        self.calls.append(args)
        if self.failure and self.failure(args):
            raise subprocess.CalledProcessError(1, args)
        if args[:3] == ("git", "status", "--porcelain"):
            return ""
        if args[:3] == ("git", "rev-parse", "HEAD") or args[-1] == "version":
            return SHA
        if "config" in args:
            return json.dumps({"services": {"app": {
                "environment": self.settings,
                "ports": [{"target": 8081, "host_ip": "127.0.0.1", "published": "6604"}],
            }}})
        return ""

    def test_failed_build_or_backup_preserves_running_release(self):
        for fail in (lambda a: "build" in a, lambda a: "scripts/backup.py" in a):
            with self.subTest(fail=fail):
                self.calls.clear()
                self.failure = fail
                with self.assertRaises(subprocess.CalledProcessError):
                    deploy.deploy()
                self.assertEqual(self.config.read_text(), self.original)
                self.assertFalse(any("up" in a for a in self.calls))

    def test_success_changes_only_version_and_restarts_only_app_after_backup(self):
        deploy.deploy()
        data = self.config.read_text()
        self.assertIn("PP_APP_IMAGE=ton-payment-processor:" + SHA, data)
        self.assertIn("PP_SENDING_ENABLED=false\n# keep\nOTHER='unchanged value'\n", data)
        self.assertEqual(self.config.stat().st_mode & 0o777, 0o600)
        ups = [a for a in self.calls if "up" in a]
        self.assertEqual(len(ups), 1)
        self.assertEqual(ups[0][-5:], ("up", "-d", "--no-deps", "--no-build", "app"))
        self.assertLess(next(i for i, a in enumerate(self.calls) if "scripts/backup.py" in a), self.calls.index(ups[0]))
        self.assertTrue((self.root / ".deploy/last-success.json").exists())

    def test_preflight_does_not_build_or_change_config(self):
        deploy.deploy(check=True)
        self.assertEqual(self.config.read_text(), self.original)
        self.assertFalse(any("build" in a or "up" in a for a in self.calls))

    def test_env_missing_application_settings_stops_before_build(self):
        del self.settings['PP_DATABASE_URL_FILE']
        with self.assertRaisesRegex(RuntimeError, 'PP_DATABASE_URL'):
            deploy.deploy()
        self.assertEqual(self.config.read_text(), self.original)
        self.assertFalse(any('build' in a or 'up' in a for a in self.calls))

    def test_failed_readiness_does_not_claim_success_or_roll_back(self):
        with patch.object(deploy, 'wait_for_ready', side_effect=RuntimeError('not synced')):
            with self.assertRaisesRegex(RuntimeError, 'not synced'):
                deploy.deploy()
        self.assertFalse((self.root / '.deploy/last-success.json').exists())
        self.assertEqual(json.loads((self.root / '.deploy/last-attempt.json').read_text())['phase'], 'prepared')
        self.assertEqual(sum('up' in a for a in self.calls), 1)


if __name__ == "__main__":
    unittest.main()
