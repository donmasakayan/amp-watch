#!/usr/bin/env python3
"""Minimal webhook helpers used by amp_watch.py (register-bot / wake transport).

This module resolves a caller's routine webhook, stores a key locally, and posts a wake.
"""
from __future__ import annotations

import fcntl, json, os, time, urllib.error, urllib.request

ROOT = os.environ.get("AMP_WATCH_ROOT", os.environ.get("HELM_ROOT", os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
STATE = os.environ.get("MSG_WATCH_DIR", os.path.join(ROOT, "state", "msg-watch"))
KEYS_FILE = os.environ.get("WEBHOOK_KEYS", os.path.join(ROOT, "state", "webhook-keys.json"))
WEBHOOK_BASE = os.environ.get("WEBHOOK_BASE", "")
LOCAL_KEYS_FILE = os.environ.get("WEBHOOK_KEYS_LOCAL", os.path.join(ROOT, ".webhook-keys.local.json"))


def P(name):
    return os.path.join(STATE, name)


def jload(name, default):
    try:
        with open(P(name)) as f:
            return json.load(f)
    except FileNotFoundError:
        return default
    except json.JSONDecodeError:
        os.replace(P(name), P(name) + ".corrupt-" + str(int(time.time())))
        return default


def jsave(name, data):
    os.makedirs(STATE, exist_ok=True)
    tmp = P(name) + ".tmp-%d" % os.getpid()
    with open(tmp, "w") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, P(name))


def load_registry():
    return jload("webhooks.json", {"version": 1, "bots": {}})


def _read_keys(path):
    try:
        with open(path) as f:
            return (json.load(f) or {}).get("keys") or {}
    except (OSError, json.JSONDecodeError):
        return {}


def load_keys():
    """Optional platform-synced keys, overlaid with box-local keys (mode 600)."""
    keys = dict(_read_keys(LOCAL_KEYS_FILE))
    keys.update(_read_keys(KEYS_FILE))
    return keys


def set_local_key(webhook_id, key):
    keys = _read_keys(LOCAL_KEYS_FILE)
    keys[webhook_id] = key
    _write_json_atomic(LOCAL_KEYS_FILE, {"version": 1, "keys": keys}, 0o600)


class Locked:
    """Exclusive lock for the webhook registry and the local key file."""

    def __enter__(self):
        os.makedirs(STATE, exist_ok=True)
        self._fh = open(os.path.join(STATE, ".registry.lock"), "a")
        fcntl.flock(self._fh.fileno(), fcntl.LOCK_EX)
        return self

    def __exit__(self, *_exc):
        try:
            fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
        finally:
            self._fh.close()


def _read_bytes(path):
    try:
        with open(path, "rb") as f:
            return f.read()
    except OSError:
        return None


def _restore_bytes(path, blob):
    if blob is None:
        try:
            os.remove(path)
        except OSError:
            pass
        return
    tmp = path + ".restore-%d" % os.getpid()
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(blob)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _write_json_atomic(path, obj, mode):
    d = os.path.dirname(path) or "."
    os.makedirs(d, exist_ok=True)
    tmp = path + ".tmp-%d" % os.getpid()
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(obj, f, ensure_ascii=False, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    except Exception:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


def commit_bot_registration(agent_id, record, webhook_id=None, key=None):
    """Write the registry and, when key is not None, the local key file.

    Both files are prepared first. If either replace fails, both are put back
    to the bytes they had on entry (or removed if they did not exist).
    Hold Locked() around this so two register-bot calls cannot interleave.
    """
    reg_path = P("webhooks.json")
    old_reg = _read_bytes(reg_path)
    old_keys = _read_bytes(LOCAL_KEYS_FILE) if key is not None else None
    reg = load_registry()
    reg.setdefault("version", 1)
    reg.setdefault("bots", {}).setdefault(agent_id, {}).update(record)
    reg_tmp = key_tmp = None
    try:
        reg_tmp = reg_path + ".tmp-%d" % os.getpid()
        _dump_tmp(reg_tmp, reg, 0o644)
        if key is not None:
            keys = _read_keys(LOCAL_KEYS_FILE)
            keys[webhook_id] = key
            key_tmp = LOCAL_KEYS_FILE + ".tmp-%d" % os.getpid()
            _dump_tmp(key_tmp, {"version": 1, "keys": keys}, 0o600)
        os.replace(reg_tmp, reg_path)
        reg_tmp = None
        if key_tmp:
            try:
                os.replace(key_tmp, LOCAL_KEYS_FILE)
                key_tmp = None
            except Exception:
                _restore_bytes(reg_path, old_reg)
                raise
    except Exception:
        for tmp in (reg_tmp, key_tmp):
            if tmp:
                try:
                    os.remove(tmp)
                except OSError:
                    pass
        _restore_bytes(reg_path, old_reg)
        if key is not None:
            _restore_bytes(LOCAL_KEYS_FILE, old_keys)
        raise
    return reg


def _dump_tmp(tmp, obj, mode):
    d = os.path.dirname(tmp) or "."
    os.makedirs(d, exist_ok=True)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.chmod(tmp, mode)


def resolve_webhook(agent_id):
    """-> (url, key, info) or (None, None, reason)"""
    bot = load_registry()["bots"].get(agent_id)
    if not bot or not bot.get("webhook_id"):
        return None, None, "no webhook registered for this agent in state/msg-watch/webhooks.json"
    key = load_keys().get(bot["webhook_id"])
    if not key:
        return None, None, f"webhook {bot['webhook_id']} has no key in {KEYS_FILE}"
    url = bot.get("url") or (WEBHOOK_BASE + bot["webhook_id"] if WEBHOOK_BASE else None)
    return url, key, bot


def http_post(url, key, payload, timeout=20):
    body = json.dumps(payload, ensure_ascii=False).encode()
    req = urllib.request.Request(url, data=body, method="POST", headers={
        "Authorization": "Bearer " + key, "Content-Type": "application/json", "User-Agent": "amp-watch/1"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read(300).decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read(300).decode("utf-8", "replace")
    except (urllib.error.URLError, OSError) as e:
        return None, str(e)[:200]


def retryable(code, body=""):
    # platform returns HTTP 400 for its global automation-run rate limit; that is transient
    if code == 400 and "rate limit" in (body or "").lower():
        return True
    return code is None or code >= 500 or code in (408, 425, 429)
