#!/usr/bin/env python3
"""Offline checks for an Amp Watch checkout and its local runtime files."""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import stat
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit


ACCOUNT_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
SPACE_SLUG_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)
PLACEHOLDER_RE = re.compile(r"(?:<[^>]+>|example|placeholder|00000000-0000-4000-8000-0000000000xx)", re.I)


class Doctor:
    def __init__(self, root: Path, source_root: Path, setup: bool = False):
        self.root = root
        self.source_root = source_root
        self.setup = setup
        self.state = Path(os.environ.get("AMP_WATCH_DIR") or root / "state" / "amp-watch")
        self.cred_root = Path(os.environ.get("AMP_CRED_ROOT") or root / ".amp")
        self.fatal = False
        self.owner_missing = False
        self.required_missing = False
        self.next_steps: list[str] = []
        self.config: dict = {}
        self.registry: dict = {}
        self.keys: dict[str, str] = {}

    def line(self, level: str, message: str, next_step: str | None = None) -> None:
        suffix = f"; next: {next_step}" if next_step else ""
        print(f"{level} {message}{suffix}")
        if next_step and next_step not in self.next_steps:
            self.next_steps.append(next_step)

    def missing(self, message: str, next_step: str, owner: bool = False) -> None:
        self.line("MISSING", message, next_step)
        self.required_missing = True
        if owner:
            self.owner_missing = True

    def warning(self, message: str, next_step: str) -> None:
        self.line("WARN", message, next_step)

    def broken(self, message: str, next_step: str) -> None:
        self.line("WARN", message, next_step)
        self.fatal = True

    def setup_runtime(self) -> None:
        if not self.root.is_dir():
            self.broken("AMP_WATCH_ROOT is not a directory", "clone the repository into the persistent workspace")
            return
        example_config = self.source_root / "config" / "config.example.json"
        example_allowlist = self.source_root / "config" / "allowlist.example.json"
        if not example_config.is_file() or not example_allowlist.is_file():
            self.broken("tracked configuration examples are missing", "restore config/config.example.json and config/allowlist.example.json")
            return
        try:
            self.state.mkdir(parents=True, exist_ok=True)
            for source, target in ((example_config, self.state / "config.json"), (example_allowlist, self.state / "allowlist.json")):
                if not target.exists():
                    shutil.copyfile(source, target)
                os.chmod(target, 0o600)
            os.chmod(self.state, 0o700)
        except OSError:
            self.broken("runtime setup could not create the state directory", "create the persistent state directory and retry setup")
            return
        self.line("OK", "setup copied absent runtime files and kept existing contents")

    def check_root(self) -> None:
        if not self.root.is_dir():
            self.broken("AMP_WATCH_ROOT is not a directory", "clone the repository into the persistent workspace")
            return
        if not os.access(self.root, os.R_OK):
            self.broken("AMP_WATCH_ROOT is not readable", "grant read access to the persistent workspace")
            return
        self.line("OK", f"AMP_WATCH_ROOT is readable ({self.root})")

    def check_tracked_files(self) -> None:
        required = (
            "README.md",
            "AGENTS.md",
            "scripts/amp_watch.py",
            "scripts/amp_api_keys.py",
            "scripts/amp_login.sh",
            "scripts/amp_watch_selftest.sh",
            "scripts/amp_watch_doctor.sh",
            "config/config.example.json",
            "config/allowlist.example.json",
        )
        for relative in required:
            path = self.root / relative
            if not path.is_file():
                self.broken(f"required file is missing: {relative}", "restore the checkout from the owner supplied repository")
        if not self.fatal:
            self.line("OK", "required checkout files are present")

    def read_json(self, path: Path, label: str, owner: bool = False) -> object | None:
        if not path.is_file():
            self.missing(f"{label} is missing", f"run bash scripts/amp_watch_doctor.sh setup", owner=owner)
            return None
        try:
            with path.open(encoding="utf-8") as handle:
                return json.load(handle)
        except (OSError, ValueError):
            self.broken(f"{label} is not valid JSON", f"replace {path} with valid JSON")
            return None

    def check_mode(self, path: Path, label: str) -> None:
        try:
            mode = stat.S_IMODE(path.stat().st_mode)
        except OSError:
            return
        if mode != 0o600:
            self.missing(f"{label} is mode {mode:04o}", f"chmod 600 {path}", owner=True)

    @staticmethod
    def slug(value: object) -> str:
        return re.sub(r"[^a-z0-9]+", "-", str(value or "").lower()).strip("-")

    @staticmethod
    def valid_uuid(value: object) -> bool:
        text = str(value or "")
        return bool(UUID_RE.fullmatch(text)) and not text.lower().startswith("00000000-0000-4000-8000-0000000000")

    def check_config(self) -> None:
        config_path = self.state / "config.json"
        value = self.read_json(config_path, "runtime config.json", owner=True)
        if value is None:
            return
        if not isinstance(value, dict):
            self.broken("runtime config.json must contain an object", "replace config.json with the configuration example and edit its fields")
            return
        self.config = value
        self.check_mode(config_path, "runtime config.json")
        list_fields = ("accounts", "permissions", "admin_callers", "selfreg_accounts")
        map_fields = ("bot_logins", "roster")
        for field in list_fields:
            if field not in value:
                continue
            if not isinstance(value.get(field), list):
                self.broken(f"config field {field} must be a list", f"edit config.json and set {field} to a JSON list")
        for field in map_fields:
            if not isinstance(value.get(field), dict):
                self.broken(f"config field {field} must be an object", f"edit config.json and set {field} to a JSON object")
        accounts_value = value.get("accounts")
        accounts = [str(item).strip().lower() for item in accounts_value if isinstance(item, str)] if isinstance(accounts_value, list) else []
        if not accounts:
            self.missing("config accounts is empty", "add the owner approved Amp account name", owner=True)
        for account in accounts:
            if not ACCOUNT_RE.fullmatch(account):
                self.broken("config contains an invalid account name", "use lowercase account names with letters, digits, dots, underscores, or hyphens")
            if PLACEHOLDER_RE.search(account):
                self.missing(f"account {account} is still a placeholder", "replace placeholder account names with owner approved accounts", owner=True)
        roster = value.get("roster") if isinstance(value.get("roster"), dict) else {}
        logins = value.get("bot_logins") if isinstance(value.get("bot_logins"), dict) else {}
        if not roster:
            self.missing("config roster is empty", "add each real Grok Bot agent UUID supplied by the owner", owner=True)
        for caller, agent in roster.items():
            caller_name = self.slug(caller)
            if not self.valid_uuid(agent):
                self.missing(f"roster entry {caller_name or 'unnamed'} has a placeholder or invalid UUID", "replace it with the real Grok Bot agent UUID supplied by the owner", owner=caller_name in {"owner", self.slug(value.get("owner_label"))})
            if caller_name not in {self.slug(k) for k in logins}:
                self.missing(f"bot_logins has no mapping for {caller_name or 'unnamed'}", "map each caller to its owner approved account", owner=caller_name in {"owner", self.slug(value.get("owner_label"))})
        for caller, account in logins.items():
            if str(account).strip().lower() not in accounts:
                self.broken(f"bot_logins maps {self.slug(caller) or 'unnamed'} to an unknown account", "add the account to accounts or correct bot_logins")
        if isinstance(value.get("permissions"), list) and not value["permissions"]:
            self.warning("permissions is empty and denies all actions", "keep it empty until the owner reviews the policy")
        if isinstance(value.get("admin_callers"), list) and not value["admin_callers"]:
            self.warning("admin_callers is empty and denies policy edits", "keep it empty until the owner reviews the policy")
        if not isinstance(value.get("policy"), dict):
            self.broken("config policy must be an object", "add the policy object from config/config.example.json")

        self.check_spaces(value.get("spaces"))

        if roster and logins:
            self.line("OK", "configured caller UUIDs and login mappings are present")

    @staticmethod
    def space_url_id(value: object) -> str:
        if not isinstance(value, str):
            return ""
        try:
            parsed = urlsplit(value.strip())
        except ValueError:
            return ""
        if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
            return ""
        host = (parsed.hostname or "").lower()
        parts = [part for part in parsed.path.split("/") if part]
        if host not in {"ampcode.com", "www.ampcode.com"}:
            return ""
        if len(parts) != 2 or parts[0].lower() not in {"threads", "space", "spaces"}:
            return ""
        return parts[1]

    def check_spaces(self, value: object) -> None:
        """Validate optional spaces without making an empty/missing map required."""
        if value is None or value == {}:
            return
        if not isinstance(value, dict):
            self.broken("config field spaces must be an object", "edit config.json and set spaces to a JSON object")
            return
        for raw_slug, raw_entry in value.items():
            name = str(raw_slug or "")
            if not SPACE_SLUG_RE.fullmatch(name):
                self.broken(f"config space slug {name!r} is invalid", "use lowercase letters, digits, and hyphens for space slugs")
                continue
            if isinstance(raw_entry, str):
                raw_entry = {"url" if raw_entry.strip().lower().startswith(("http://", "https://")) else "id": raw_entry.strip()}
            if not isinstance(raw_entry, dict):
                self.broken(f"config space {name} must be an object with id or url", "edit spaces entries to include id or url")
                continue
            ident = str(raw_entry.get("id") or "").strip()
            url = str(raw_entry.get("url") or "").strip()
            if not ident and not url:
                self.broken(f"config space {name} needs id or url", "edit the space entry to include id or url")
                continue
            url_ident = self.space_url_id(url) if url else ""
            if url and not url_ident:
                self.broken(f"config space {name} has an invalid url", "use a complete http(s) space URL")
            if ident and url_ident and ident.lower() != url_ident.lower():
                self.broken(f"config space {name} has mismatched id and url", "make the id match the final URL path component")

    def check_allowlist(self) -> None:
        allowlist_path = self.state / "allowlist.json"
        value = self.read_json(allowlist_path, "runtime allowlist.json", owner=True)
        if value is None:
            return
        if not isinstance(value, dict):
            self.broken("runtime allowlist.json must contain an object", "replace allowlist.json with the configuration example")
            return
        self.check_mode(allowlist_path, "runtime allowlist.json")
        if not isinstance(value.get("lanes"), list) or not isinstance(value.get("thread_ids"), list):
            self.broken("allowlist lanes and thread_ids must be lists", "edit allowlist.json and keep lanes and thread_ids as JSON lists")
            return
        self.line("OK", "runtime allowlist.json is valid")

    def mode(self, account: str) -> str | None:
        script = self.source_root / "scripts" / "amp_api_keys.py"
        if not script.is_file():
            self.broken("amp_api_keys.py is missing", "restore scripts/amp_api_keys.py")
            return None
        env = dict(os.environ)
        env.update({
            "AMP_WATCH_ROOT": str(self.root),
            "AMP_WATCH_DIR": str(self.state),
            "AMP_CRED_ROOT": str(self.cred_root),
            "AMP_API_KEYS_FILE": os.environ.get("AMP_API_KEYS_FILE", str(self.root / ".amp-api-keys.local.json")),
            "AMP_OP_DISABLED": "1",
        })
        env.pop("AMP_EMIT_API_KEY", None)
        try:
            result = subprocess.run(
                [sys.executable, str(script), "mode", account],
                cwd=str(self.root), env=env, capture_output=True, text=True, timeout=5,
            )
        except (OSError, subprocess.TimeoutExpired):
            return None
        text = (result.stdout or "").strip()
        if result.returncode != 0 or text not in {"api-key", "device-login"}:
            return None
        return text

    def check_accounts(self) -> None:
        accounts = self.config.get("accounts") if isinstance(self.config.get("accounts"), list) else []
        for raw in accounts:
            if not isinstance(raw, str):
                continue
            account = raw.strip().lower()
            mode = self.mode(account)
            if mode is None:
                self.broken(f"account {account} auth mode could not be read", "run the doctor with Python3 and a valid config")
                continue
            if mode == "api-key":
                self.line("OK", f"account {account} auth mode is api-key")
                continue
            login_file = self.cred_root / account / "data" / "amp" / "secrets.json"
            if login_file.is_file():
                self.line("OK", f"account {account} auth mode is device-login and login data is present")
            else:
                self.missing(f"account {account} has no API key or device login", f"run scripts/amp_login.sh {account} start or store a key with set-api-key --from-env", owner=account in {self._owner_account()})

    def _owner_account(self) -> str:
        labels = {"owner", self.slug(self.config.get("owner_label"))}
        logins = self.config.get("bot_logins") if isinstance(self.config.get("bot_logins"), dict) else {}
        for caller, account in logins.items():
            if self.slug(caller) in labels:
                return str(account).strip().lower()
        return ""

    def check_amp(self) -> None:
        candidates: list[Path] = []
        explicit = os.environ.get("AMP_BIN")
        if explicit:
            candidates.append(Path(explicit))
        found = shutil.which("amp")
        if found:
            candidates.append(Path(found))
        candidates.append(Path.home() / ".local" / "bin" / "amp")
        for candidate in candidates:
            try:
                if candidate.is_file() and os.access(candidate, os.X_OK):
                    self.line("OK", f"Amp CLI is executable ({candidate})")
                    return
            except OSError:
                continue
        self.missing("Amp CLI is missing from AMP_BIN, PATH, and ~/.local/bin/amp", "run scripts/amp_watch_ensure.sh only after owner approval for the download", owner=True)

    @staticmethod
    def valid_webhook_url(value: object) -> bool:
        if not isinstance(value, str) or not value:
            return False
        try:
            parsed = urlsplit(value)
        except ValueError:
            return False
        return parsed.scheme in {"http", "https"} and bool(parsed.netloc)

    @staticmethod
    def webhook_path_id(value: object) -> str:
        if not isinstance(value, str):
            return ""
        try:
            path = urlsplit(value).path.rstrip("/")
        except ValueError:
            return ""
        return path.rsplit("/", 1)[-1].lower() if path else ""

    def read_optional_json(self, path: Path, label: str) -> object | None:
        if not path.exists():
            return None
        try:
            with path.open(encoding="utf-8") as handle:
                return json.load(handle)
        except (OSError, ValueError):
            self.broken(f"{label} is not valid JSON", f"replace {path} with valid JSON")
            return None

    def check_webhooks(self) -> None:
        registry_path = self.state.parent / "msg-watch" / "webhooks.json"
        registry_value = self.read_optional_json(registry_path, "webhook registry")
        if registry_value is None:
            self.missing("webhook registry is absent", "register a full webhook URL after the owner supplies it", owner=True)
            return
        if not isinstance(registry_value, dict) or not isinstance(registry_value.get("bots"), dict):
            self.broken("webhook registry has an invalid structure", "replace state/msg-watch/webhooks.json with a valid registry")
            return
        self.registry = registry_value
        keys: dict[str, str] = {}
        key_paths = [Path(os.environ.get("WEBHOOK_KEYS_LOCAL", self.root / ".webhook-keys.local.json")), Path(os.environ.get("WEBHOOK_KEYS", self.root / "state" / "webhook-keys.json"))]
        for path in key_paths:
            value = self.read_optional_json(path, "webhook key file")
            if value is None:
                continue
            if not isinstance(value, dict) or not isinstance(value.get("keys"), dict):
                self.broken("webhook key file has an invalid structure", "replace the webhook key file with a valid keys object")
                continue
            for webhook_id, key in value["keys"].items():
                if isinstance(webhook_id, str) and isinstance(key, str) and key.strip():
                    keys[webhook_id] = key
        self.keys = keys
        roster = self.config.get("roster") if isinstance(self.config.get("roster"), dict) else {}
        base = os.environ.get("WEBHOOK_BASE", "").strip()
        for caller, agent in roster.items():
            name = self.slug(caller) or "unnamed"
            record = registry_value["bots"].get(str(agent))
            if not isinstance(record, dict):
                self.missing(f"caller {name} has no webhook registry entry", "register-bot with the complete URL supplied by the owner", owner=True)
                continue
            webhook_id = record.get("webhook_id")
            if not isinstance(webhook_id, str) or not UUID_RE.fullmatch(webhook_id):
                self.missing(f"caller {name} has no valid webhook UUID", "register-bot with the complete URL supplied by the owner", owner=True)
                continue
            url = record.get("url")
            if self.valid_webhook_url(url) and self.webhook_path_id(url) == webhook_id.lower():
                self.line("OK", f"caller {name} has a saved webhook URL")
            elif base:
                self.line("OK", f"caller {name} uses WEBHOOK_BASE for its webhook URL")
            else:
                self.missing(f"caller {name} has no valid saved webhook URL", "register-bot with the complete URL or set WEBHOOK_BASE", owner=True)
            if webhook_id in keys:
                self.line("OK", f"caller {name} has a webhook sender key")
            else:
                self.missing(f"caller {name} has no webhook sender key", "register-bot again with --key-env after the owner supplies the sender key", owner=True)

    def run(self) -> int:
        if self.setup:
            self.setup_runtime()
        self.check_root()
        if not self.root.is_dir():
            return self.finish(1)
        self.check_tracked_files()
        self.check_config()
        self.check_allowlist()
        if self.config:
            self.check_accounts()
        self.check_amp()
        self.check_webhooks()
        if self.fatal:
            return self.finish(1)
        if self.owner_missing or self.required_missing:
            return self.finish(2)
        return self.finish(0)

    def finish(self, code: int) -> int:
        if self.next_steps:
            print("WARN SUMMARY next steps:")
            for step in self.next_steps:
                print(f"WARN next: {step}")
        return code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--root", required=True)
    parser.add_argument("--source-root", required=True)
    parser.add_argument("--mode", choices=("check", "setup"), default="check")
    args = parser.parse_args(argv)
    return Doctor(Path(args.root).resolve(), Path(args.source_root).resolve(), args.mode == "setup").run()


if __name__ == "__main__":
    sys.exit(main())
