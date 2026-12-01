"""Shared offline fixture for the generic Amp watcher tests."""
from __future__ import annotations

import contextlib
import atexit
import importlib
import io
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def generic_config(**overrides):
    """Return a complete offline configuration shared by the unittest suites."""
    config = {
        "accounts": ["example-org", "example-workspace", "example-bot-3", "example-bot-2", "owner"],
        "bot_logins": {
            "example-bot": "example-org",
            "example-bot-2": "example-workspace",
            "example-bot-3": "example-org",
            "owner": "example-org",
        },
        "handoff_bot": "owner",
        "roster": {
            "example-bot": "00000000-0000-4000-8000-000000000001",
            "example-bot-2": "00000000-0000-4000-8000-000000000002",
            "example-bot-3": "00000000-0000-4000-8000-000000000003",
            "owner": "00000000-0000-4000-8000-000000000004",
        },
        "permissions": [
            {"bot": "example-bot", "accounts": ["example-org"], "mode": "allowlist"},
            {"bot": "example-bot-2", "accounts": ["example-workspace"], "mode": "allowlist"},
            {"bot": "example-bot-3", "accounts": ["example-org"], "mode": "owner_ok_only"},
            {"bot": "owner", "accounts": ["example-org"], "mode": "allow"},
        ],
        "admin_callers": ["owner"],
        "owner_ok": "fixture-owner-approval",
        "owner_label": "Owner",
        "account_emails": {},
        "timezone": "UTC",
        "selfreg_accounts": ["example-org"],
        "policy": {
            "require_send_choice": True,
            "send_now_enabled": False,
            "selfreg_min_reason_chars": 12,
            "live_tests_require_owner_ok": True,
            "hold_exemptions_require_owner": True,
            "child_env_keep": ["GENERIC_READONLY_URL"],
        },
        "allowed_models": [],
        "default_model": "",
    }
    policy_keys = {
        "require_send_choice", "send_now_enabled", "selfreg_min_reason_chars",
        "selfreg_min_reason12", "live_tests_require_owner_ok",
        "hold_exemptions_require_owner", "child_env_keep",
    }
    for key, value in overrides.items():
        if key == "policy" and isinstance(value, dict):
            config["policy"].update(value)
        elif key in policy_keys:
            config["policy"][key] = value
        else:
            config[key] = value
    return config


class Fixture:
    def __init__(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="aw-ut-"))
        atexit.register(shutil.rmtree, self.tmp, ignore_errors=True)
        self.old_env = dict(os.environ)
        os.environ.update({
            "AMP_WATCH_ROOT": str(self.tmp),
            "AMP_WATCH_DIR": str(self.tmp / "state" / "amp-watch"),
            "AMP_CRED_ROOT": str(self.tmp / ".amp"),
            "AMP_API_KEYS_FILE": str(self.tmp / ".amp-api-keys.local.json"),
            "AMP_OP_DISABLED": "1",
        })
        (self.tmp / "state" / "amp-watch").mkdir(parents=True)
        self.config = generic_config()
        self.write_config()
        self.write_allowlist()
        for name in list(sys.modules):
            if name in {"amp_watch", "amp_api_keys", "msg_watch", "amp_watch_report"}:
                del sys.modules[name]
        scripts = str(ROOT / "scripts")
        if scripts not in sys.path:
            sys.path.insert(0, scripts)
        self.aw = importlib.import_module("amp_watch")
        self.aak = importlib.import_module("amp_api_keys")

    def write_config(self):
        path = self.tmp / "state" / "amp-watch" / "config.json"
        path.write_text(json.dumps(self.config, indent=2) + "\n")

    def write_allowlist(self, value=None):
        value = value or {"note": "fixture", "lanes": [], "thread_ids": []}
        (self.tmp / "state" / "amp-watch" / "allowlist.json").write_text(json.dumps(value, indent=2) + "\n")

    @contextlib.contextmanager
    def capture(self):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            yield out, err

    def close(self):
        os.environ.clear()
        os.environ.update(self.old_env)
        shutil.rmtree(self.tmp, ignore_errors=True)


def check(label, value):
    if not value:
        raise AssertionError(label)


def main(test_name, body):
    fixture = Fixture()
    try:
        body(fixture)
        print(f"{test_name}: PASS")
    finally:
        fixture.close()
