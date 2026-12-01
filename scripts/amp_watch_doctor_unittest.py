#!/usr/bin/env python3
"""Offline tests for doctor and setup. No Amp calls, network, login, or install."""
from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
TMP = Path(tempfile.mkdtemp(prefix="amp-watch-doctor-"))


def run(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    env.update({
        "AMP_WATCH_ROOT": str(root),
        "AMP_WATCH_DIR": str(root / "state" / "amp-watch"),
        "AMP_CRED_ROOT": str(root / ".amp"),
        "AMP_BIN": str(root / "bin" / "amp"),
        "AMP_OP_DISABLED": "1",
        "WEBHOOK_KEYS_LOCAL": str(root / ".webhook-keys.local.json"),
        "WEBHOOK_KEYS": str(root / "state" / "webhook-keys.json"),
        "AMP_API_KEYS_FILE": str(root / ".amp-api-keys.local.json"),
        "PATH": os.environ.get("PATH", ""),
    })
    return subprocess.run(
        ["bash", str(ROOT / "scripts" / "amp_watch_doctor.sh"), *args],
        cwd=str(ROOT), env=env, text=True, capture_output=True, timeout=15,
    )


def check(label: str, value: bool, detail: str = "") -> None:
    if not value:
        raise AssertionError(f"{label}: {detail}")
    print(f"PASS {label}")


def main() -> None:
    old_webhook_base = None
    try:
        for relative in ("README.md", "AGENTS.md"):
            shutil.copy2(ROOT / relative, TMP / relative)
        shutil.copytree(ROOT / "config", TMP / "config")
        (TMP / "scripts").mkdir()
        for name in ("amp_watch.py", "amp_api_keys.py", "amp_login.sh", "amp_watch_selftest.sh", "amp_watch_doctor.sh"):
            shutil.copy2(ROOT / "scripts" / name, TMP / "scripts" / name)
        amp = TMP / "bin" / "amp"
        amp.parent.mkdir()
        amp.write_text("#!/bin/sh\nexit 0\n")
        amp.chmod(0o755)

        state = TMP / "state" / "amp-watch"
        state.mkdir(parents=True)
        owner_agent = "12345678-1234-4234-8234-123456789abc"
        caller_agent = "12345678-1234-4234-8234-123456789abd"
        config = {
            "accounts": ["owner-account", "worker-account"],
            "bot_logins": {"owner": "owner-account", "caller": "worker-account"},
            "roster": {"owner": owner_agent, "caller": caller_agent},
            "owner_label": "Owner",
            "permissions": [],
            "admin_callers": [],
            "policy": {},
        }
        config_path = state / "config.json"
        config_path.write_text(json.dumps(config) + "\n")
        config_path.chmod(0o600)
        allowlist_path = state / "allowlist.json"
        allowlist_path.write_text(json.dumps({"lanes": [], "thread_ids": []}) + "\n")
        allowlist_path.chmod(0o600)
        login_file = TMP / ".amp" / "owner-account" / "data" / "amp" / "secrets.json"
        login_file.parent.mkdir(parents=True)
        login_file.write_text("{}\n")
        os.environ["AMP_API_KEY_WORKER_ACCOUNT"] = "doctor-fixture-secret"
        registry = state.parent / "msg-watch"
        registry.mkdir()
        (registry / "webhooks.json").write_text(json.dumps({"version": 1, "bots": {
            owner_agent: {"webhook_id": "12345678-1234-4234-8234-123456789abe", "url": "https://hooks.example.invalid/automations/webhook/12345678-1234-4234-8234-123456789abe"},
            caller_agent: {"webhook_id": "12345678-1234-4234-8234-123456789abf", "url": "https://hooks.example.invalid/automations/webhook/12345678-1234-4234-8234-123456789abf"},
        }}) + "\n")
        (TMP / ".webhook-keys.local.json").write_text(json.dumps({"keys": {
            "12345678-1234-4234-8234-123456789abe": "sender-key-one",
            "12345678-1234-4234-8234-123456789abf": "sender-key-two",
        }}) + "\n")
        (TMP / ".webhook-keys.local.json").chmod(0o600)
        registry_path = registry / "webhooks.json"
        key_path = TMP / ".webhook-keys.local.json"
        good_registry = registry_path.read_bytes()
        good_keys = key_path.read_bytes()
        old_webhook_base = os.environ.pop("WEBHOOK_BASE", None)

        result = run(TMP)
        check("doctor passes a complete offline fixture", result.returncode == 0, result.stdout + result.stderr)
        check("doctor uses safe status words", all(line.startswith(("OK ", "MISSING ", "WARN ")) for line in result.stdout.splitlines() if line), result.stdout)
        check("doctor does not print API key", "doctor-fixture-secret" not in result.stdout + result.stderr)
        check("doctor reports saved webhook URL without printing it", "saved webhook URL" in result.stdout and "hooks.example.invalid" not in result.stdout)
        check("doctor prints a final next-step summary", "WARN SUMMARY next steps:" in result.stdout)

        registry_path.unlink()
        missing_registry = run(TMP)
        check("missing webhook registry is required", missing_registry.returncode == 2 and "MISSING webhook registry" in missing_registry.stdout, missing_registry.stdout)
        registry_path.write_bytes(good_registry)

        key_path.unlink()
        missing_key = run(TMP)
        check("missing webhook sender key is required", missing_key.returncode == 2 and "MISSING caller owner has no webhook sender key" in missing_key.stdout, missing_key.stdout)
        key_path.write_bytes(good_keys)

        saved_registry = json.loads(good_registry)
        saved_registry["bots"][owner_agent].pop("url")
        registry_path.write_text(json.dumps(saved_registry) + "\n")
        missing_url = run(TMP)
        check("missing saved webhook URL is required", missing_url.returncode == 2 and "MISSING caller owner has no valid saved webhook URL" in missing_url.stdout, missing_url.stdout)
        registry_path.write_bytes(good_registry)

        config_path.write_text('{"owner_ok":"fixture-secret"')
        malformed = run(TMP)
        check("doctor rejects malformed JSON with local failure", malformed.returncode == 1, malformed.stdout + malformed.stderr)
        check("malformed JSON output does not expose content", "fixture-secret" not in malformed.stdout + malformed.stderr)

        config_path.write_text(json.dumps({
            "accounts": None,
            "bot_logins": "not-a-mapping",
            "roster": 42,
            "policy": [],
        }) + "\n")
        malformed_structure = run(TMP)
        check(
            "doctor rejects malformed config structures safely",
            malformed_structure.returncode == 1 and "Traceback" not in malformed_structure.stdout + malformed_structure.stderr,
            malformed_structure.stdout + malformed_structure.stderr,
        )

        config_path.unlink()
        allowlist_path.unlink()
        setup = run(TMP, "setup")
        check("setup creates absent config and allowlist", config_path.is_file() and allowlist_path.is_file(), setup.stdout)
        check("setup applies mode 600", stat.S_IMODE(config_path.stat().st_mode) == 0o600 and stat.S_IMODE(allowlist_path.stat().st_mode) == 0o600)
        config_path.write_text('{"sentinel":true}\n')
        run(TMP, "setup")
        check("setup does not overwrite existing config", config_path.read_text() == '{"sentinel":true}\n')
        print("amp_watch_doctor_unittest: PASS")
    finally:
        os.environ.pop("AMP_API_KEY_WORKER_ACCOUNT", None)
        if old_webhook_base is not None:
            os.environ["WEBHOOK_BASE"] = old_webhook_base
        shutil.rmtree(TMP, ignore_errors=True)


if __name__ == "__main__":
    main()
