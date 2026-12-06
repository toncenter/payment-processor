#!/usr/bin/env python3
"""Deploy the current clean Git commit on the deployment host."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]


def run(*args, capture=False, env=None):
    result = subprocess.run(args, check=True, text=True, cwd=ROOT, env=env,
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout.strip() if capture else None


def write_env(path, values):
    """Replace only image/version keys; never source or print this file."""
    lines = path.read_text().splitlines()
    seen = set()
    for i, line in enumerate(lines):
        key = line.split("=", 1)[0]
        if key in values:
            lines[i] = key + "=" + values[key]
            seen.add(key)
    lines.extend(key + "=" + value for key, value in values.items() if key not in seen)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".deploy-env-")
    try:
        with os.fdopen(fd, "w") as out:
            out.write("\n".join(lines) + "\n")
            out.flush()
            os.fsync(out.fileno())
        os.chmod(name, path.stat().st_mode & 0o777)
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def wait_for_ready(url, sending_enabled, timeout=120):
    deadline = time.monotonic() + timeout
    last = "no response"
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url + "/readyz", timeout=5) as response:
                assert response.status == 200
            with urllib.request.urlopen(url + "/v1/status", timeout=5) as response:
                status = json.load(response)
            if (status["is_synced"] and not status["sending"]["blocked"]
                    and status["sending"]["enabled"] == sending_enabled):
                return {"is_synced": True, "max_seq": status["max_seq"],
                        "sending_enabled": status["sending"]["enabled"],
                        "sending_deferred": status["sending"]["deferred"]}
            last = "not synced, sending blocked, or sending flag differs"
        except (OSError, ValueError, KeyError, AssertionError):
            last = "health/status unavailable"
        time.sleep(2)
    raise RuntimeError("Processor did not become ready: " + last)


def deploy(check=False):
    if run("git", "status", "--porcelain", capture=True):
        raise RuntimeError("Commit or remove working-tree changes before deploying")
    sha = run("git", "rev-parse", "HEAD", capture=True)
    image = "ton-payment-processor:" + sha
    env = dict(os.environ, PP_SOURCE_COMMIT=sha, PP_APP_IMAGE=image)
    compose = ["docker", "compose", "--env-file", ".env", "-f", "compose.yaml"]

    def dc(*args, capture=False):
        return run(*compose, *args, capture=capture, env=env)

    config = json.loads(dc("config", "--format", "json", capture=True))
    app = config["services"]["app"]
    settings = app["environment"]
    for key in ("PP_NETWORK", "PP_COLD_WALLET_ADDRESS", "PP_WEBHOOKS_API_URL", "PP_INDEXER_API_URL"):
        if not settings.get(key):
            raise RuntimeError(key + " is not configured; set it in .env as in .env.example")
    for key in ("PP_DATABASE_URL", "PP_SEED", "PP_WEBHOOKS_API_TOKEN", "PP_INDEXER_API_KEY", "PP_SUBSCRIPTION_SECRET", "PP_CONSUMER_TOKEN"):
        if bool(settings.get(key)) == bool(settings.get(key + "_FILE")):
            raise RuntimeError("Set exactly one of " + key + " and " + key + "_FILE")
    if not settings.get("PP_SUBSCRIPTION_ID"):
        raise RuntimeError("Subscription is not configured")
    if settings["PP_SENDING_ENABLED"] not in ("true", "false"):
        raise RuntimeError("PP_SENDING_ENABLED must be true or false")
    port = next(p for p in app["ports"] if int(p["target"]) == 8081)
    if port.get("host_ip") in (None, "0.0.0.0", "::"):
        raise RuntimeError("Private listener must be bound to an explicit private IP")
    host = port["host_ip"]
    url = "http://" + ("[" + host + "]" if ":" in host else host) + ":" + str(port["published"])
    dc("exec", "-T", "db", "pg_isready", "-U", "pp", "-d", "pp")
    print("Processor commit:", sha, flush=True)
    if check:
        print("Preflight OK; no build, restart, or configuration change")
        return

    # Build and backup must succeed before changing the selected runtime image.
    dc("build", "app")
    actual = run("docker", "run", "--rm", "--network", "none", image,
                 "version", capture=True)
    if actual != sha:
        raise RuntimeError("Built binary version does not match the Git commit")
    backup = run(sys.executable, "scripts/backup.py", capture=True)
    receipt = {"commit": sha, "image": image, "started_at": time.time(),
               "phase": "prepared", "backup": backup}
    state = ROOT / ".deploy/last-attempt.json"
    state.write_text(json.dumps(receipt, indent=2) + "\n")
    write_env(ROOT / ".env", {"PP_SOURCE_COMMIT": sha, "PP_APP_IMAGE": image})
    dc("up", "-d", "--no-deps", "--no-build", "app")
    receipt["health"] = wait_for_ready(url, settings["PP_SENDING_ENABLED"] == "true")
    actual = dc("exec", "-T", "app", "/payment-processor", "version", capture=True)
    if actual != sha:
        raise RuntimeError("Running binary version does not match the Git commit")
    receipt.update(phase="verified", finished_at=time.time())
    state.write_text(json.dumps(receipt, indent=2) + "\n")
    (ROOT / ".deploy/last-success.json").write_text(state.read_text())
    print("Deployed processor", sha, json.dumps(receipt["health"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="preflight without deploying")
    args = parser.parse_args()
    os.umask(0o077)
    (ROOT / ".deploy").mkdir(exist_ok=True)
    with (ROOT / ".deploy/lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        deploy(args.check)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, subprocess.CalledProcessError) as exc:
        raise SystemExit("Deploy failed: " + str(exc)
                         + ". Check the running service; no automatic rollback is performed.")
