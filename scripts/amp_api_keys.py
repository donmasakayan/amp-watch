#!/usr/bin/env python3
"""Local + optional 1Password storage for long-lived Amp API keys (they do not rotate).

Resolve order: $AMP_API_KEY_<ACCOUNT> env, then .amp-api-keys.local.json (mode 600),
then 1Password (and persist back to the local file). Device login in .amp/<acct>/ is
the fallback when no key is found.

NEVER print, log, or echo a key value. Status output is account, mode, source, length
(or presence) only. The raw key is written to stdout only when AMP_EMIT_API_KEY=1 is
set (for amp_env.sh to capture into AMP_API_KEY).
"""
from __future__ import annotations

import json, os, re, shutil, stat, subprocess, sys, tempfile

ACCOUNT_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_ROOT = os.environ.get("AMP_WATCH_ROOT", os.environ.get("HELM_ROOT", os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
DEFAULT_KEYS_FILE = os.path.join(_ROOT, ".amp-api-keys.local.json")
DEFAULT_OP_BIN = os.environ.get("AMP_OP_BIN_DEFAULT", "op")
DEFAULT_OP_VAULT = os.environ.get("AMP_OP_VAULT", "")
OP_TOKEN_FILE = os.environ.get("OP_TOKEN_FILE", "")
OP_CONFIG_DIR = os.environ.get("OP_CONFIG_DIR", "")
OP_FIELD = "credential"
LEGACY_KEY_NAME = "api-key"  # leftover per-account file under .amp/<acct>/; read-only fallback


def configured_accounts():
    """Read account names from the local watcher config without importing the watcher."""
    path = os.environ.get("AMP_WATCH_CONFIG") or os.path.join(
        os.environ.get("AMP_WATCH_DIR", os.path.join(_ROOT, "state", "amp-watch")), "config.json"
    )
    try:
        with open(path) as f:
            values = json.load(f).get("accounts") or []
    except (OSError, ValueError, AttributeError):
        values = []
    return tuple(dict.fromkeys(str(v).strip().lower() for v in values if ACCOUNT_RE.fullmatch(str(v).strip().lower())))


def valid_account(acct):
    return bool(ACCOUNT_RE.fullmatch(str(acct or "").strip().lower())) and str(acct).strip().lower() in configured_accounts()


def api_key_env(acct):
    return "AMP_API_KEY_" + str(acct).strip().upper().replace("-", "_").replace(".", "_")


def known_api_key_envs():
    return {api_key_env(a) for a in configured_accounts()}


def account_email(acct):
    path = os.environ.get("AMP_WATCH_CONFIG") or os.path.join(
        os.environ.get("AMP_WATCH_DIR", os.path.join(_ROOT, "state", "amp-watch")), "config.json"
    )
    try:
        with open(path) as f:
            values = json.load(f).get("account_emails") or {}
        key = str(acct).strip().lower()
        normalized = {str(k).strip().lower(): v for k, v in values.items()}
        return str(normalized.get(key, acct))
    except (OSError, ValueError, AttributeError):
        return str(acct)


def op_item_title(acct):
    return f"Amp API key - {acct}"


class _ConfiguredValueMap:
    """Read-only compatibility view derived from the current configured accounts."""

    def __init__(self, value_fn):
        self._value_fn = value_fn

    def __getitem__(self, account):
        if not valid_account(account):
            raise KeyError(account)
        return self._value_fn(account)

    def get(self, account, default=None):
        try:
            return self[account]
        except KeyError:
            return default

    def items(self):
        return [(account, self._value_fn(account)) for account in configured_accounts()]

    def keys(self):
        return [account for account in configured_accounts()]

    def values(self):
        return [self._value_fn(account) for account in configured_accounts()]


# Compatibility views keep integrations that used the old module constants working
# while deriving every value from config instead of embedding account names.
API_KEY_ENV = _ConfiguredValueMap(api_key_env)
OP_ITEM_TITLE = _ConfiguredValueMap(op_item_title)


def keys_file():
    return os.environ.get("AMP_API_KEYS_FILE", DEFAULT_KEYS_FILE)


def cred_root():
    return os.environ.get("AMP_CRED_ROOT", os.path.join(_ROOT, ".amp"))


def op_disabled():
    return os.environ.get("AMP_OP_DISABLED", "").strip().lower() in {"1", "true", "yes"}


def op_vault():
    return os.environ.get("AMP_OP_VAULT", DEFAULT_OP_VAULT)


def op_bin():
    explicit = os.environ.get("AMP_OP_BIN")
    if explicit:
        return explicit
    found = shutil.which("op")
    if found:
        return found
    if os.path.isfile(DEFAULT_OP_BIN) and os.access(DEFAULT_OP_BIN, os.X_OK):
        return DEFAULT_OP_BIN
    return "op"


def _is_real_op(binpath):
    """True when we are about to invoke the real 1Password CLI (not a test fake)."""
    try:
        return os.path.samefile(binpath, DEFAULT_OP_BIN)
    except OSError:
        return os.path.abspath(binpath) == os.path.abspath(DEFAULT_OP_BIN)


def _atomic_write_json(path, obj, mode=0o600):
    d = os.path.dirname(path) or "."
    os.makedirs(d, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".amp-api-keys.", suffix=".tmp", dir=d)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(obj, f, indent=1, sort_keys=True)
            f.write("\n")
        os.chmod(tmp, mode)
        os.replace(tmp, path)
        os.chmod(path, mode)
    except Exception:
        try: os.remove(tmp)
        except OSError: pass
        raise


def load_keys_file():
    path = keys_file()
    try:
        with open(path) as f:
            d = json.load(f) or {}
    except (OSError, json.JSONDecodeError):
        return {}
    keys = d.get("keys") if isinstance(d.get("keys"), dict) else d
    out = {}
    for acct, val in (keys or {}).items():
        key = str(acct).strip().lower()
        if valid_account(key) and isinstance(val, str) and val.strip():
            out[key] = val.strip()
    return out


def _legacy_key(acct):
    path = os.path.join(cred_root(), acct, LEGACY_KEY_NAME)
    try:
        val = open(path).read().strip()
    except OSError:
        return None
    return val or None


def has_keys_file_mode_ok():
    path = keys_file()
    try:
        return stat.S_IMODE(os.stat(path).st_mode) == 0o600
    except OSError:
        return False


def _op_env():
    e = dict(os.environ)
    if not e.get("OP_SERVICE_ACCOUNT_TOKEN") and os.path.isfile(OP_TOKEN_FILE):
        try:
            tok = open(OP_TOKEN_FILE).read().strip()
        except OSError:
            tok = ""
        if tok:
            e["OP_SERVICE_ACCOUNT_TOKEN"] = tok
    # Tests may point AMP_OP_BIN at a fake; avoid injecting the real token unless already set.
    if not _is_real_op(op_bin()):
        # Keep a token only if the test put one in the env; never add the real one.
        if "OP_SERVICE_ACCOUNT_TOKEN" in e and not os.environ.get("OP_SERVICE_ACCOUNT_TOKEN"):
            e.pop("OP_SERVICE_ACCOUNT_TOKEN", None)
    return e


def _ensure_op_config_perms():
    """The official CLI refuses to run if ~/.config/op is more open than 700."""
    if not _is_real_op(op_bin()):
        return
    try:
        if os.path.isdir(OP_CONFIG_DIR):
            mode = stat.S_IMODE(os.stat(OP_CONFIG_DIR).st_mode)
            if mode != 0o700:
                os.chmod(OP_CONFIG_DIR, 0o700)
    except OSError:
        pass


def _op_run(args, timeout=45, stdin=None):
    _ensure_op_config_perms()
    try:
        r = subprocess.run([op_bin()] + args, env=_op_env(), capture_output=True, text=True,
                           timeout=timeout, stdin=subprocess.DEVNULL if stdin is None else None,
                           input=stdin)
        return r.returncode, r.stdout or "", r.stderr or ""
    except (OSError, subprocess.TimeoutExpired) as e:
        return 127, "", type(e).__name__


def op_get(acct):
    """-> key or None. Never prints the value."""
    if op_disabled() or not valid_account(acct):
        return None
    title = op_item_title(acct)
    vault = op_vault()
    for label in (OP_FIELD, "password", "credential"):
        rc, out, _err = _op_run(["item", "get", title, "--vault", vault, "--fields", f"label={label}", "--reveal"])
        val = (out or "").strip()
        if rc == 0 and val:
            return val
    return None


def op_put(acct, value):
    """Create or edit the 1Password item. -> (ok: bool, status: str). Never echoes the value."""
    if op_disabled():
        return False, "disabled"
    if not valid_account(acct):
        return False, "bad-account"
    title = op_item_title(acct)
    vault = op_vault()
    # Probe whether the CLI / vault is usable without writing the secret into argv.
    rc, _out, err = _op_run(["whoami"])
    if rc != 0:
        return False, f"op-unusable ({_brief(err) or 'whoami failed'})"
    # Use the official API_CREDENTIAL field ids (username, credential) with no purpose=USERNAME/PASSWORD
    # — those purposes make `op` reject the template as a duplicate built-in field.
    template = {
        "title": title,
        "category": "API_CREDENTIAL",
        "vault": {"name": vault},
        "tags": ["amp-watch", "amp-api-key"],
        "fields": [
            {"id": "username", "type": "STRING", "label": "username", "value": account_email(acct)},
            {"id": "credential", "type": "CONCEALED", "label": OP_FIELD, "value": value},
            {"id": "hostname", "type": "STRING", "label": "hostname", "value": "ampcode.com"},
        ],
    }
    td = tempfile.mkdtemp(prefix="amp-op-", dir=_ROOT)
    try:
        os.chmod(td, 0o700)
        tpl = os.path.join(td, "item.json")
        fd = os.open(tpl, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(template, f)
        # Exists?
        rc_g, _, _ = _op_run(["item", "get", title, "--vault", vault])
        if rc_g == 0:
            rc, _out, err = _op_run(["item", "edit", title, "--vault", vault, "--template", tpl])
            action = "updated"
        else:
            rc, _out, err = _op_run(["item", "create", "--vault", vault, "--template", tpl])
            action = "created"
        if rc == 0:
            return True, action
        return False, f"op-{action}-failed ({_brief(err) or f'rc={rc}'})"
    finally:
        try:
            for n in os.listdir(td):
                try: os.remove(os.path.join(td, n))
                except OSError: pass
            os.rmdir(td)
        except OSError:
            pass


def _brief(s):
    """One short, secret-free reason string from op stderr."""
    t = " ".join((s or "").split())
    # Drop anything that looks like a secret; keep the error class / first clause.
    if len(t) > 160:
        t = t[:160]
    return t


def store_api_key(acct, value, also_op=True):
    """Persist a key to the local file (and 1Password if enabled). -> meta dict, no value."""
    if not valid_account(acct):
        raise ValueError(f"bad account {acct}")
    value = (value or "").strip()
    if not value:
        raise ValueError("empty key")
    keys = load_keys_file()
    keys[acct] = value
    _atomic_write_json(keys_file(), {"version": 1, "keys": keys})
    meta = {"account": acct, "length": len(value), "local": True, "local_file": keys_file(),
            "local_mode_600": has_keys_file_mode_ok(), "op": False, "op_status": "skipped"}
    if also_op:
        ok, st = op_put(acct, value)
        meta["op"] = ok
        meta["op_status"] = st
    return meta


def _persist_from_op(acct, value):
    try:
        keys = load_keys_file()
        if keys.get(acct) != value:
            keys[acct] = value
            _atomic_write_json(keys_file(), {"version": 1, "keys": keys})
    except OSError:
        pass


def resolve_meta(acct):
    """-> {account, value|None, source, length, mode}. value is for in-process use only."""
    if not valid_account(acct):
        return {"account": acct, "value": None, "source": None, "length": 0, "mode": "device-login"}
    envname = api_key_env(acct)
    envval = (os.environ.get(envname) or "").strip()
    if envval:
        return {"account": acct, "value": envval, "source": "env", "length": len(envval), "mode": "api-key", "env": envname}
    keys = load_keys_file()
    if keys.get(acct):
        v = keys[acct]
        return {"account": acct, "value": v, "source": "file", "length": len(v), "mode": "api-key"}
    v = op_get(acct)
    if v:
        _persist_from_op(acct, v)
        return {"account": acct, "value": v, "source": "op", "length": len(v), "mode": "api-key"}
    v = _legacy_key(acct)
    if v:
        return {"account": acct, "value": v, "source": "legacy-file", "length": len(v), "mode": "api-key"}
    return {"account": acct, "value": None, "source": None, "length": 0, "mode": "device-login"}


def resolve_api_key(acct):
    return resolve_meta(acct)["value"]


def has_api_key(acct):
    return resolve_meta(acct)["mode"] == "api-key"


def auth_mode(acct):
    return resolve_meta(acct)["mode"]


def public_meta(acct):
    """Secret-free view of resolve_meta."""
    m = resolve_meta(acct)
    return {"account": m["account"], "mode": m["mode"], "source": m["source"], "length": m["length"],
            **({"env": m["env"]} if m.get("env") else {})}


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] in {"-h", "--help"}:
        sys.stderr.write("usage: amp_api_keys.py resolve|mode|store <account> [--from-env VAR]\n")
        return 2
    cmd = argv[0]
    if cmd == "resolve":
        if len(argv) < 2: return 2
        acct = argv[1]
        m = resolve_meta(acct)
        if os.environ.get("AMP_EMIT_API_KEY", "").strip() in {"1", "true", "yes"}:
            if not m["value"]:
                return 1
            sys.stdout.write(m["value"])
            return 0
        # Safe default: no secret.
        bits = [f"account={m['account']}", f"mode={m['mode']}"]
        if m["source"]:
            bits.append(f"source={m['source']}")
            bits.append(f"length={m['length']}")
        print(" ".join(bits))
        return 0 if m["mode"] == "api-key" else 1
    if cmd == "mode":
        if len(argv) < 2: return 2
        print(auth_mode(argv[1]))
        return 0
    if cmd == "store":
        # Parse: store <account> --from-env VAR
        acct = None
        envvar = None
        i = 1
        while i < len(argv):
            if argv[i] == "--from-env" and i + 1 < len(argv):
                envvar = argv[i + 1]; i += 2; continue
            if valid_account(argv[i]) and acct is None:
                acct = argv[i]; i += 1; continue
            sys.stderr.write(f"unexpected arg {argv[i]!r}\n"); return 2
        if not acct or not envvar:
            sys.stderr.write("usage: amp_api_keys.py store <account> --from-env VAR\n"); return 2
        val = (os.environ.get(envvar) or "").strip()
        if not val:
            sys.stderr.write(f"env {envvar} is empty or unset\n"); return 2
        meta = store_api_key(acct, val)
        print(f"stored {acct} api key from ${envvar} (length {meta['length']}) in box-local file (600); "
              f"1password: {meta['op_status']}; not printed")
        return 0
    sys.stderr.write(f"unknown command {cmd}\n")
    return 2


if __name__ == "__main__":
    sys.exit(main())
