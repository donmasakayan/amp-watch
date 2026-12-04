#!/usr/bin/env python3
"""amp_watch.py - event-driven Amp thread watcher for configurable accounts and callers.

Callers subscribe to Amp threads. One daemon listens to `amp top --stream-jsonl` for each account, reconciles
against `amp threads export`, and wakes subscribed callers in batches. It records events locally and sends no
prompt unless a caller asks it to start or continue a thread. See the kit README.

  amp_watch.py subscribe   --thread <id|url> --by <name> [--account <account>] [--once] [--note TEXT]
                           [--goal TEXT] [--stall-minutes N]   (a followed thread stays OPEN until archived / done / unsubscribed)
  amp_watch.py unsubscribe --thread <id|url> --by <Bot>
  amp_watch.py list [--by <Bot>] [--json]
  amp_watch.py idle    [--by <Bot>] [--json]                 (open followed threads that are not running, with age; for sweeps)
  amp_watch.py stalled [--by <Bot>] [--json]                 (read-only dry run: which open threads are STALLED and who would be woken)
  amp_watch.py resolve --thread <id|url> --by <Bot> --as continued|archived|blocker|done [--text TEXT]   (clears a STALLED item)
  amp_watch.py done    --thread <id|url> --by <Bot> --reason TEXT   (goal reached: close the follow; = resolve --as done)
  amp_watch.py start   --by <name> --account <account> (--prompt TEXT | --prompt-file F) [--title T] [--lane L] [--reason "why"] [--owner-ok VALUE] [--dry-run] ...
  amp_watch.py continue --by <name> --thread <id|url> (--prompt TEXT | --prompt-file F) (--queue | --steer) [--account A] [--reason "why"] [--owner-ok VALUE] [--dry-run]
      --owner-ok is accepted only when it equals config.json "owner_ok".
      --queue = wait for the current turn to end (follow-ups, anything that can wait); --steer (alias --now) = correction/context for the work in progress.
                           A caller on a configured self-registration account may register an unlisted thread with --reason.
  amp_watch.py space label --thread <id|url> --space <configured slug|id|url> --by <name> [--account A]
  amp_watch.py spaces label --thread <id|url> --space <configured slug|id|url> --by <name> [--account A]
  amp_watch.py selfreg [--since 24h] [--json]               (read-only: recent self-registrations)
  amp_watch.py read --thread <id|url> [--account A]          (always allowed; amp threads markdown)
  amp_watch.py status [--json]
  amp_watch.py inbox --by <name> [--ack]                    (wakes for callers with no webhook)
  amp_watch.py allowlist [show | add-thread <id> [--note N] | add-lane --name N --keyword K ... | remove-thread <id> | remove-lane --name N] --by <admin>
                           (show is open to all; every change needs a configured admin caller. Callers self-register via start/continue --reason)
  amp_watch.py report [--since 24h|--since-last] [--mark] [--json]   (compact daily summary of the local logs; see AMP-WATCH.md)
  amp_watch.py hold --reason TEXT    (HOLD mode: keep recording events; send no wakes except to configured exemptions)
  amp_watch.py release               (leave HOLD; held wakes go out batched, one per caller)
  amp_watch.py exempt add|remove|list --bot NAME  (HOLD exemptions require configured owner approval)
  amp_watch.py login-alert-sweep     (raise/clear ALERT-login-expired.<acct> from the login-expired flags; no Amp calls; used by ensure.sh)
  amp_watch.py set-api-key --account <acct> --from-env VAR   (store a long-lived Amp API key; never printed)
  amp_watch.py run | once | check-logins
"""
import argparse, datetime as dt, fcntl, hmac, json, os, queue, re, select, shutil, signal, sqlite3, subprocess, sys, tempfile, threading, time, traceback, uuid, warnings
from zoneinfo import ZoneInfo
from urllib.parse import urlsplit

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import amp_api_keys as aak
ROOT = os.environ.get("AMP_WATCH_ROOT", os.environ.get("HELM_ROOT", os.path.dirname(HERE)))
STATE = os.environ.get("AMP_WATCH_DIR", os.path.join(ROOT, "state", "amp-watch"))
AMP_BIN = os.environ.get("AMP_BIN", os.path.expanduser("~/.local/bin/amp"))
AMP_CRED_ROOT = os.environ.get("AMP_CRED_ROOT", os.path.join(ROOT, ".amp"))
UTC = ZoneInfo("UTC")
DEFAULT_MODEL = ""

POLICY_KEYS = (
    "require_send_choice",
    "send_now_enabled",
    "selfreg_min_reason_chars",
    "live_tests_require_owner_ok",
    "hold_exemptions_require_owner",
    "child_env_keep",
)
POLICY_ALIASES = {"selfreg_min_reason_chars": "selfreg_min_reason12"}

DEFAULT_CFG = {
    "batch_window_s": 30,        # per bot, window after the first pending event
    "min_wake_gap_s": 60,        # min seconds between wakes to the same bot (merge into next wake)
    "flap_gap_s": 120,           # same thread+bot: events closer than this are held, not dropped
    "stuck_min": 30,             # working thread with no activity this long = news
    "stall_min": 20,             # followed OPEN thread idle (finished/errored/waiting) this long = STALLED must-act item (per-sub --stall-minutes overrides)
    "stall_renotify_min": 120,   # unresolved STALLED item: re-notify at most this often (never while a previous one is still undelivered)
    "stall_verify_min": 30,      # resolve --as continued|archived is a claim: if the thread has not moved/archived after this long, re-raise it
    "stall_blocker_recheck_h": 24,  # resolve --as blocker: remind the bot again after this long if the thread still has not moved
    "stall_check_s": 60,         # daemon stall scan period (DB only, no Amp calls)
    "stall_enabled": True,
    "stall_bots": "*",
    "subscribe_wake_enabled": True,  # Nov 24: subscribing to a thread that is ALREADY finished/errored/waiting (idle under its stall threshold) queues an
                                 # immediate must-act wake ("finished before you subscribed: read and act now"); older idle threads are left to the stall scan           # "*" = every bot, or a list of bot names (case-insensitive) that get STALLED wakes (staged rollout)
    "reconcile_s": 900,
    "stream_quiet_s": 600,       # no line from `amp top` this long -> reconnect (reconciler is the net)
    "wake_fail_limit": 3,
    "wake_backoff_s": [30, 120, 300],
    "msg_max": 300,
    "export_workers": 1,         # export worker threads per account (1: Amp refresh tokens are single-use; see acct_lock) (exports never run on the stream-reader or tick/heartbeat threads)
    "amp_lock_wait_s": 240,      # max wait for the per-account Amp lock before giving up on one call
    "amp_lock": "auto",         # auto: serialize device-login calls, allow API-key calls concurrently; always: serialize every call
    "export_queue_max": 32,      # bounded queue per account; overflow is coalesced into PENDING_EVAL (retried by the tick)
    "export_min_gap_s": 10,      # per thread: at most one `amp threads export` per this many seconds (extra triggers coalesce)
    "export_rl_backoff_s": 60,   # per thread: first backoff after a rate-limit error; doubles per consecutive one
    "export_rl_backoff_max_s": 900,
    "export_err_backoff_s": 30,  # other export errors (timeout, bad json): first backoff, doubles
    "export_err_backoff_max_s": 600,
    # Nov 24 perf: (1) idle skip: reconcile asks `amp threads list` (2 cheap calls per account) and re-exports an idle thread only when
    # its list fingerprint (updated|messageCount|archived) changed, or idle_full_export_s passed. (2) giant lane: big threads export on
    # a separate per-account worker with a longer timeout (and, under API-key auth, without the account lock) so they never block others.
    "idle_skip_enabled": True,
    "idle_list_limit": 500,      # threads per `amp threads list` page (Amp max 500; newest first)
    "idle_list_pages": 4,        # at most this many pages per list (2000 threads); a followed thread not in the list is exported as before
    "idle_full_export_s": 21600, # an idle thread is fully re-exported at least this often even if its fingerprint is unchanged (6 h)
    "giant_msgs": 2000,          # export >= this many messages -> giant lane
    "giant_ms": 30000,           # or last export took >= this long (or timed out) -> giant lane
    "giant_export_timeout_s": 240,
    "giant_queue_max": 4,        # bounded per account; overflow coalesces into PENDING_EVAL like the normal lane
    "giant_lock": "auto",        # auto: hold the account lock only for device-login auth (API keys do not rotate); "always" | "never"
    "health_s": 3600,            # health snapshot period
    "checkpoint_s": 600,         # SQLite WAL checkpoint(TRUNCATE) period
    "log_retention_days": 30,
    "accounts": [],
    "account_defaults": {},
    "spaces": {},
    "roster": {},
    "bot_logins": {},
    "handoff_bot": "",
    "admin_callers": [],
    "permissions": [],
    "owner_ok": "",
    "owner_label": "Owner",
    "account_emails": {},
    "timezone": "UTC",
    "title_prefixes": {},
    "orb_provider": "",
    "allowed_models": [],
    "default_model": "",
    "selfreg_accounts": [],
    "policy": {
        "require_send_choice": True,
        "send_now_enabled": False,
        "selfreg_min_reason_chars": 12,
        "live_tests_require_owner_ok": True,
        "hold_exemptions_require_owner": True,
        "child_env_keep": [],
    },
}

# Offline tests only: set AMP_WATCH_TEST_ROSTER=1 before import to load clearly-fake IDs.
# Never used in production. Production roster comes from state/amp-watch/config.json.
_TEST_ROSTER = {
    "example-bot": "00000000-0000-4000-8000-000000000001",
    "example-bot-2": "00000000-0000-4000-8000-000000000002",
    "owner": "00000000-0000-4000-8000-000000000003",
}
DEFAULT_ALLOWLIST = {
    "note": "Callers may start or continue only configured lanes or explicit thread ids. A configured caller may self-register with --reason.",
    "lanes": [],
    "thread_ids": [],
}


def now_dt(): return dt.datetime.now(configured_timezone())
def iso(d=None): return (d or now_dt()).isoformat(timespec="seconds")
def now_ts(): return time.time()
def p(*a): return os.path.join(STATE, *a)
def slug(s):
    """Canonical caller identity: case and separators (space, underscore, hyphen) collapse together."""
    return re.sub(r"[^a-z0-9]+", "-", str(s or "").lower()).strip("-")


def account_slug(s):
    """Canonical account identity for comparisons while retaining configured display spelling."""
    return slug(s)


ACCOUNT_DEFAULT_KEYS = ("orb_provider", "default_model")


def _nonblank_string(value):
    """Return a stripped string, or an empty string for other/blank values."""
    return value.strip() if isinstance(value, str) else ""


def _normalize_account_defaults(value):
    """Normalize optional per-account orb/model defaults from local config."""
    if not isinstance(value, dict):
        return {}
    out = {}
    for account, raw in _slugged_map(value).items():
        account_key = account_slug(account)
        if not account_key or not isinstance(raw, dict):
            continue
        entry = {}
        for key in ACCOUNT_DEFAULT_KEYS:
            cleaned = _nonblank_string(raw.get(key))
            if cleaned:
                entry[key] = cleaned
        if entry and account_key not in out:
            out[account_key] = entry
    return out


def _slugged_map(value):
    out = {}
    for key, item in (value or {}).items():
        canonical = slug(key)
        if canonical and canonical not in out:
            out[canonical] = item
    return out


# ---------------------------------------------------------------- logging / config
# Two sinks, both JSON lines, never any secrets: state/amp-watch/events.jsonl (legacy, one file) and
# state/amp-watch/logs/YYYY-MM-DD.jsonl (configured date, 30-day retention, what `report` reads). Every record has a level.
_loglock = threading.Lock()
LOGS_DIR = lambda: p("logs")
LEVEL_OF = {
    "export_error": "warn", "wake_failed": "warn", "handoff": "error", "login_expired": "error", "refused": "warn",
    "stream_end": "warn", "stream_badline": "warn", "stream_handler_error": "error", "tick_error": "error", "reconcile_error": "error",
    "recover_requeued": "warn", "login_probe_inconclusive": "warn", "stream_stderr": "warn", "stream_reconnecting": "warn",
    "thread_crash": "error", "daemon_unclean_prev_exit": "error", "stuck_detected": "warn", "flap_hold": "warn",
    "export_rate_limited": "warn", "log_error": "error", "wal_checkpoint_busy": "warn",
    "hold": "warn", "hold_seen": "warn", "stall_notify": "warn", "login_alert": "error", "login_alert_error": "error", "login_alert_wake_failed": "error",
}
SECRET_RE = re.compile(r"(?i)(" + r"bearer\s+" + r")[A-Za-z0-9._~+/=-]{8,}|((?:api[_-]?key|token|secret|authorization|password)[\"'=: ]+)[^\s\"',}]{6,}|\bsg" + r"amp_\w+|\b[A-Za-z0-9_-]{40,}\b")

def scrub(x, n=600):
    return SECRET_RE.sub(lambda m: (m.group(1) or m.group(2) or "") + "[redacted]", str(x))[:n]

def _append(path, line):
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try: os.write(fd, line.encode("utf-8"))
    finally: os.close(fd)

def log(event, level=None, ts_override=None, **kw):
    level = level or LEVEL_OF.get(event, "info")
    rec = {"ts": ts_override or iso(), "level": level, "event": event, "pid": os.getpid(), **kw}
    line = json.dumps(rec, ensure_ascii=False, default=str) + "\n"
    with _loglock:
        try:
            os.makedirs(STATE, exist_ok=True)
            f = p("events.jsonl")
            try:
                if os.path.exists(f) and os.path.getsize(f) > 20_000_000: os.replace(f, f + ".1")
            except OSError: pass
            _append(f, line)
            os.makedirs(LOGS_DIR(), mode=0o700, exist_ok=True)
            day = ((parse_iso_dt(ts_override) if ts_override else None) or now_dt()).strftime("%Y-%m-%d")
            _append(os.path.join(LOGS_DIR(), day + ".jsonl"), line)
        except OSError as e:
            sys.stderr.write(f"amp_watch log write failed: {e}\n")
    return rec

def parse_iso_dt(s):
    try: return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(configured_timezone())
    except Exception: return None

def prune_logs(days=None, now=None):
    """Delete logs/YYYY-MM-DD.jsonl older than `days` (default cfg log_retention_days). -> list of removed names."""
    days = days or load_cfg()["log_retention_days"]
    cutoff = ((now or now_dt()).date() - dt.timedelta(days=days))
    gone = []
    try: names = os.listdir(LOGS_DIR())
    except OSError: return gone
    for n in names:
        m = re.fullmatch(r"(\d{4}-\d{2}-\d{2})\.jsonl", n)
        if m and dt.date.fromisoformat(m.group(1)) < cutoff:
            try: os.remove(os.path.join(LOGS_DIR(), n)); gone.append(n)
            except OSError: pass
    if gone: log("log_pruned", removed=gone, retention_days=days)
    return gone

STATS = {k: 0 for k in ("exports", "export_errors", "rate_limited", "coalesced", "dedupe", "events", "wakes_ok", "wakes_failed", "stream_lines")}
_stats_lock = threading.Lock()
def stat(k, n=1):
    with _stats_lock: STATS[k] = STATS.get(k, 0) + n


def load_cfg():
    cfg = json.loads(json.dumps(DEFAULT_CFG))
    if os.environ.get("AMP_WATCH_TEST_ROSTER", "").strip() == "1":
        cfg["roster"].update(_TEST_ROSTER)
    try:
        with open(p("config.json")) as handle:
            user = json.load(handle)
        policy_user = user.get("policy") if isinstance(user.get("policy"), dict) else {}
        for k, v in user.items():
            if k == "policy" and isinstance(v, dict):
                cfg["policy"].update(v)
            elif k == "account_defaults":
                cfg[k] = _normalize_account_defaults(v)
            elif k in ("roster", "bot_logins", "title_prefixes", "account_emails") and isinstance(v, dict):
                current = _slugged_map(cfg.get(k))
                for caller, item in v.items():
                    canonical = slug(caller)
                    if canonical and canonical not in current:
                        current[canonical] = item
                cfg[k] = current
            elif k in POLICY_KEYS or k in POLICY_ALIASES.values():
                # Policy knobs are resolved below. Top-level copies remain accepted
                # only as deprecated fallbacks, never as competing canonical values.
                continue
            elif k in ACCOUNT_DEFAULT_KEYS:
                cfg[k] = _nonblank_string(v)
            else: cfg[k] = v
    except (OSError, ValueError):
        user = {}
        policy_user = {}
    if "model" in user:
        warnings.warn("top-level config key 'model' is deprecated; use default_model", DeprecationWarning, stacklevel=2)
        if "default_model" not in user:
            cfg["default_model"] = _nonblank_string(user.get("model"))
    for key in POLICY_KEYS:
        alias = POLICY_ALIASES.get(key)
        if key in user:
            warnings.warn(f"top-level policy key {key!r} is deprecated; use policy.{key}", DeprecationWarning, stacklevel=2)
        if alias and alias in user:
            warnings.warn(f"top-level policy key {alias!r} is deprecated; use policy.{key}", DeprecationWarning, stacklevel=2)
        if alias and alias in policy_user:
            warnings.warn(f"policy key {alias!r} is deprecated; use policy.{key}", DeprecationWarning, stacklevel=2)
        if key in policy_user:
            value = policy_user[key]
        elif alias and alias in policy_user:
            value = policy_user[alias]
        elif key in user:
            value = user[key]
        elif alias and alias in user:
            value = user[alias]
        else:
            value = cfg["policy"].get(key)
        if key == "selfreg_min_reason_chars":
            value = _coerce_selfreg_min_reason(value)
        cfg["policy"][key] = value
        if alias:
            cfg["policy"].pop(alias, None)
    return cfg


def resolve_account_default(cfg, account, key, explicit=None):
    """Resolve a per-account setting from explicit, account, global, then empty."""
    defaults = cfg.get("account_defaults")
    account = defaults.get(account_slug(account), {}) if isinstance(defaults, dict) else {}
    account = account if isinstance(account, dict) else {}
    return (_nonblank_string(explicit)
            or _nonblank_string(account.get(key))
            or _nonblank_string(cfg.get(key)))


def _coerce_selfreg_min_reason(value):
    """Normalize the new integer setting and its old boolean representation."""
    if isinstance(value, bool):
        return 12 if value else 0
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 12


def policy_value(cfg, key, default=None):
    """Read a policy value from its canonical nested mapping.

    Direct dictionaries used by small integrations may still provide the old
    flattened shape; loaded runtime configs never do, so the nested value wins.
    """
    cfg = cfg or {}
    policy = cfg.get("policy")
    if isinstance(policy, dict) and key in policy:
        return policy[key]
    return cfg.get(key, default)


def cfg_accounts(cfg=None):
    cfg = cfg or load_cfg()
    out = []; seen = set()
    for value in (cfg.get("accounts") or []):
        item = str(value).strip(); key = account_slug(item)
        if key and key not in seen:
            seen.add(key); out.append(item)
    return out


def configured_account(value, cfg=None):
    """Return the configured display spelling for an account identity."""
    item = str(value or "").strip()
    key = account_slug(item)
    for configured in cfg_accounts(cfg):
        if account_slug(configured) == key:
            return configured
    return item


# Spaces are deliberately an allowlisted map.  A caller may use the configured
# slug, id, or URL, but never an arbitrary Amp space value.
SPACE_SLUG_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
SPACE_URL_RE = re.compile(r"^https?://[^/]+(?:/.*)?$", re.I)


def _space_url_id(value):
    """Return the id from a supported complete Amp thread/space URL."""
    try:
        parsed = urlsplit(str(value or "").strip())
    except ValueError:
        return ""
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
        return ""
    host = (parsed.hostname or "").lower()
    parts = [part for part in parsed.path.split("/") if part]
    if host not in {"ampcode.com", "www.ampcode.com"} or len(parts) != 2 or parts[0].lower() not in {"threads", "space", "spaces"}:
        return ""
    return parts[1]


def _space_entry(slug_name, raw):
    """Normalize one config entry or raise ValueError with a local-safe message."""
    if isinstance(raw, str):
        raw = {"url" if SPACE_URL_RE.fullmatch(raw.strip()) else "id": raw.strip()}
    if not isinstance(raw, dict):
        raise ValueError(f"spaces entry {slug_name!r} must be an object with id or url")
    ident = str(raw.get("id") or "").strip()
    url = str(raw.get("url") or "").strip()
    project = str(raw.get("project") or "").strip()
    if not ident and not url:
        raise ValueError(f"spaces entry {slug_name!r} needs id or url")
    if url and not SPACE_URL_RE.fullmatch(url):
        raise ValueError(f"spaces entry {slug_name!r} has an invalid url")
    url_ident = _space_url_id(url) if url else ""
    if url and not url_ident:
        raise ValueError(f"spaces entry {slug_name!r} has an invalid url")
    if ident and url_ident and ident.lower() != url_ident.lower():
        raise ValueError(f"spaces entry {slug_name!r} has mismatched id and url")
    canonical = ident or url
    return {"slug": slug_name, "id": ident or url_ident, "url": url, "project": project, "value": canonical,
            "label": f"space-{slug_name}"}


def configured_spaces(cfg=None):
    """Return normalized configured spaces, or raise ValueError for invalid config."""
    cfg = load_cfg() if cfg is None else cfg
    raw = cfg.get("spaces")
    if raw is None or raw == {}:
        return {}
    if not isinstance(raw, dict):
        raise ValueError("config spaces must be an object")
    out = {}
    for raw_slug, entry in raw.items():
        name = str(raw_slug or "")
        if not SPACE_SLUG_RE.fullmatch(name):
            raise ValueError(f"invalid space slug {name!r}; use lowercase letters, digits, and hyphens")
        if name in out:
            raise ValueError(f"duplicate space slug {name!r}")
        out[name] = _space_entry(name, entry)
    return out


def resolve_space(value, cfg=None):
    """Resolve a CLI slug, id, or URL to one configured space."""
    text = str(value or "").strip()
    if not text:
        return None
    spaces = configured_spaces(cfg)
    for item in spaces.values():
        if text == item["slug"] or text == item["id"] or text == item["url"]:
            return item
        if item["url"] and text.rstrip("/") == item["url"].rstrip("/"):
            return item
        if item["id"] and _space_url_id(text).lower() == item["id"].lower():
            return item
    raise ValueError(f"space {text!r} is not configured")


def space_for_arg(value, cfg=None):
    """CLI wrapper that turns invalid space config/input into a clean refusal."""
    try:
        return resolve_space(value, cfg)
    except ValueError as exc:
        sys.exit(str(exc))


def space_label(space):
    return space["label"] if space else None


class _ConfiguredAccounts:
    """Read-only compatibility view backed by the current local config.

    Older integrations imported ``ACCOUNTS`` as a module constant. Keeping a
    live view lets those callers observe a config written after import while
    preserving the empty-account default for an unconfigured installation.
    """

    def __iter__(self):
        return iter(cfg_accounts())

    def __len__(self):
        return len(cfg_accounts())

    def __contains__(self, account):
        return account in cfg_accounts()

    def __getitem__(self, index):
        return cfg_accounts()[index]

    def __repr__(self):
        return repr(cfg_accounts())


# Compatibility view for callers that used the old module constant. It never
# supplies a built-in account; values come from the local config on each read.
ACCOUNTS = _ConfiguredAccounts()


def bot_login(by, cfg=None):
    """Amp login slot for --by from config bot_logins, or None if unmapped."""
    cfg = cfg or load_cfg()
    mapping = _slugged_map(cfg.get("bot_logins"))
    return str(mapping[slug(by)]).strip() if slug(by) in mapping and mapping[slug(by)] else None


def title_prefix_for(by, acct=None, cfg=None):
    cfg = cfg or load_cfg()
    prefixes = {k: str(v).strip() for k, v in _slugged_map(cfg.get("title_prefixes")).items() if v}
    b = slug(by)
    if b in prefixes: return prefixes[b]
    login = slug(acct or bot_login(by, cfg) or "")
    if login and login in prefixes: return prefixes[login]
    return f"[{by}]" if by else ""


def selfreg_accounts(cfg=None):
    """Return accounts where a caller may self-register with a reason."""
    cfg = cfg or load_cfg()
    xs = cfg.get("selfreg_accounts") or []
    return {account_slug(a) for a in xs if account_slug(a)}


def configured_timezone(cfg=None):
    cfg = cfg or load_cfg()
    name = str(cfg.get("timezone") or "UTC").strip() or "UTC"
    try:
        return ZoneInfo(name)
    except Exception:
        return UTC


def jload(path, default):
    try: return json.load(open(path))
    except (OSError, ValueError): return default


def jsave(path, obj):
    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "w") as f:
            fd = None
            json.dump(obj, f, indent=1, ensure_ascii=False)
    finally:
        if fd is not None:
            os.close(fd)
    os.replace(tmp, path)


# ---------------------------------------------------------------- db
SCHEMA = """
CREATE TABLE IF NOT EXISTS subs(id INTEGER PRIMARY KEY, thread_id TEXT, account TEXT, bot TEXT, bot_slug TEXT, once INTEGER DEFAULT 0,
  note TEXT, baseline_key TEXT, created_at TEXT, UNIQUE(thread_id, bot));
CREATE TABLE IF NOT EXISTS threads(thread_id TEXT PRIMARY KEY, account TEXT, title TEXT, url TEXT, state TEXT, working INTEGER,
  top_updated TEXT, last_activity TEXT, last_msg_id TEXT, last_eval_at REAL, last_seen REAL, last_text TEXT, errors INTEGER DEFAULT 0,
  starter_bot TEXT);
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, key TEXT UNIQUE, thread_id TEXT, account TEXT, kind TEXT, title TEXT,
  line TEXT, last_text TEXT, source TEXT, created_at TEXT, created_ts REAL);
CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY, event_id INTEGER, bot TEXT, thread_id TEXT, status TEXT, wake_id TEXT,
  created_ts REAL, not_before REAL, delivered_ts REAL, UNIQUE(event_id, bot));
CREATE TABLE IF NOT EXISTS wakes(wake_id TEXT PRIMARY KEY, bot TEXT, status TEXT, transport TEXT, attempt INTEGER, created_at TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS bot_state(bot TEXT PRIMARY KEY, fails INTEGER DEFAULT 0, next_try REAL DEFAULT 0, last_wake_ts REAL DEFAULT 0);
CREATE TABLE IF NOT EXISTS streams(account TEXT PRIMARY KEY, connected INTEGER, pid INTEGER, started_ts REAL, last_line_ts REAL,
  restarts INTEGER DEFAULT 0, lines INTEGER DEFAULT 0, last_error TEXT);
CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS stalls(id INTEGER PRIMARY KEY, thread_id TEXT, bot TEXT, episode TEXT, first_ts REAL, last_notify_ts REAL,
  notify_count INTEGER DEFAULT 0, last_event_id INTEGER, resolved_ts REAL, resolution TEXT, resolution_text TEXT, recheck_ts REAL,
  UNIQUE(thread_id, bot, episode));
"""
_tl = threading.local()
def db():
    c = getattr(_tl, "c", None)
    if c is None:
        os.makedirs(STATE, exist_ok=True)
        c = sqlite3.connect(p("amp-watch.db"), timeout=60, isolation_level=None)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL"); c.execute("PRAGMA synchronous=NORMAL"); c.execute("PRAGMA busy_timeout=60000")
        c.execute("PRAGMA journal_size_limit=1048576")   # WAL file is truncated back to <=1 MB after a checkpoint
        c.executescript(SCHEMA)
        if "activity_ts" not in [r[1] for r in c.execute("PRAGMA table_info(events)")]:
            try: c.execute("ALTER TABLE events ADD COLUMN activity_ts REAL")   # Amp's own state-change time, for latency
            except sqlite3.OperationalError: pass
        # Nov 23 stall detection: goal / per-sub stall threshold / explicit close on subs; archived flag on threads.
        # Old rows migrate as: no goal, default threshold, open (closed_at NULL), not archived (until the next export says so).
        for tbl, col, typ in (("subs", "goal", "TEXT"), ("subs", "stall_min", "INTEGER"), ("subs", "closed_at", "TEXT"), ("subs", "closed_reason", "TEXT"),
                              ("subs", "bot_slug", "TEXT"), ("threads", "archived", "INTEGER"), ("threads", "starter_bot", "TEXT"),
                              # Nov 24 perf: export size/duration (giant lane) + `threads list` fingerprint and last cheap check (idle skip)
                              ("threads", "nmsgs", "INTEGER"), ("threads", "export_ms", "INTEGER"), ("threads", "list_fp", "TEXT"),
                              ("threads", "list_fp_ts", "REAL"), ("threads", "last_check_at", "REAL")):
            if col not in [r[1] for r in c.execute(f"PRAGMA table_info({tbl})")]:
                try: c.execute(f"ALTER TABLE {tbl} ADD COLUMN {col} {typ}")
                except sqlite3.OperationalError: pass
        for row in c.execute("SELECT id, bot, bot_slug FROM subs WHERE bot_slug IS NULL OR bot_slug='' ORDER BY id").fetchall():
            c.execute("UPDATE subs SET bot_slug=? WHERE id=?", (slug(row["bot"]), row["id"]))
        c.execute("CREATE INDEX IF NOT EXISTS subs_thread_bot_slug ON subs(thread_id, bot_slug)")
        _tl.c = c
    return c


def kv_get(k, default=None):
    r = db().execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
    return r["v"] if r else default
def kv_set(k, v): db().execute("INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, str(v)))


# ---------------------------------------------------------------- amp
def _strip_db_env(env):
    """Drop database credentials from an Amp child environment.

    Only explicitly configured read-only names remain. A caller can add
    read-only names in ``child_env_keep``; names that do not end in
    ``READONLY_URL`` are ignored.
    Common ``*_DB_*`` names are removed alongside the provider-specific
    prefixes so application database credentials do not leak to a child.
    """
    cfg = load_cfg()
    requested = policy_value(cfg, "child_env_keep", []) or []
    keep_names = {str(k).upper() for k in requested if str(k).upper().endswith("READONLY_URL")}
    for k in list(env):
        u = k.upper()
        if u in keep_names:
            continue
        if (u.startswith("NEON_") or u.startswith("PG") or u.startswith("POSTGRES") or
                u.startswith("DB_") or "_DB_" in u or "DATABASE_URL" in u):
            env.pop(k, None)
    return env


def amp_env(acct):
    """Env for one `amp` invocation. A resolved API key is exported as AMP_API_KEY (takes precedence over a
    saved device login in the XDG dirs). Other accounts' AMP_API_KEY_* values are stripped from the child env.
    Database credentials are not passed through; only configured read-only names are kept."""
    r = os.path.join(AMP_CRED_ROOT, acct)
    e = _strip_db_env(dict(os.environ))
    e.update(XDG_DATA_HOME=f"{r}/data", XDG_CONFIG_HOME=f"{r}/config", XDG_STATE_HOME=f"{r}/state", XDG_CACHE_HOME=f"{r}/cache",
             AMP_HOME=os.path.dirname(os.path.dirname(AMP_BIN)), NO_COLOR="1")
    e.pop("AMP_API_KEY", None)
    for _v in list(e):
        if _v.startswith("AMP_API_KEY_"):
            e.pop(_v, None)
    key = aak.resolve_api_key(acct)
    if key:
        e["AMP_API_KEY"] = key
    e["PATH"] = os.path.dirname(AMP_BIN) + ":" + e.get("PATH", "")
    return e


def auth_mode(acct):
    return aak.auth_mode(acct)


def has_api_key(acct):
    return aak.has_api_key(acct)


def account_ready(acct):
    """True if this account can be used: an API key is present, or a device-login cred dir exists."""
    return has_api_key(acct) or os.path.isdir(os.path.join(AMP_CRED_ROOT, acct))


class LockTimeout(Exception): pass


# The decision is process-local so status checks and repeated calls do not spam the
# structured log. The kv row is the durable last decision for operators inspecting
# a stopped daemon.
AMP_LOCK_MODE_SEEN = {}
_AMP_LOCK_MODE_SEEN = AMP_LOCK_MODE_SEEN
_AMP_LOCK_MODE_SEEN_LOCK = threading.Lock()


def amp_lock_needed(acct, cfg=None):
    """Whether calls for *acct* need the account lock.

    API-key calls are safe to overlap in ``auto`` mode; device-login calls keep
    the lock because refresh credentials rotate. Configuration and auth lookup
    failures fail closed and keep serialization enabled.
    """
    try:
        cfg = cfg if cfg is not None else load_cfg()
        mode = str(cfg.get("amp_lock", "auto") or "auto").strip().lower()
    except Exception:
        mode = "auto"
        cfg = {}
    try:
        if mode == "always":
            needed = True
        elif mode == "auto":
            needed = auth_mode(acct) != "api-key"
        else:
            # Unknown settings are unsafe to interpret as concurrent.
            needed = True
    except Exception:
        needed = True
    try:
        with _AMP_LOCK_MODE_SEEN_LOCK:
            # Seed the process-local cache from the durable decision when a
            # daemon has just started.  This keeps an unchanged auth/config
            # decision from emitting a duplicate mode event after restart,
            # while still comparing the freshly resolved decision below so a
            # changed auth mode (or a fail-closed lookup) is recorded.
            if acct not in AMP_LOCK_MODE_SEEN:
                persisted = kv_get("amp_lock_mode:" + acct)
                if persisted == "locked":
                    AMP_LOCK_MODE_SEEN[acct] = True
                elif persisted == "concurrent":
                    AMP_LOCK_MODE_SEEN[acct] = False
            previous = AMP_LOCK_MODE_SEEN.get(acct)
            if previous != needed:
                AMP_LOCK_MODE_SEEN[acct] = needed
                decision = "locked" if needed else "concurrent"
                kv_set("amp_lock_mode:" + acct, decision)
                log("amp_lock_mode", account=acct, mode=decision, cfg=mode if mode in ("auto", "always") else "auto")
    except Exception:
        # Logging must never turn a safe lock decision into an Amp failure.
        pass
    return needed


def amp_lock_status(acct, cfg=None):
    """Human-readable lock mode used by ``status``."""
    return "amp lock on" if amp_lock_needed(acct, cfg) else "amp lock off (concurrent)"


def _adjust_wait_start_for_pause(t0, last, now, pause_s=60):
    """If wall clock jumped (host pause), do not charge the frozen gap against a wait budget. -> new t0."""
    if now - last > pause_s:
        return t0 + (now - last)
    return t0


class acct_lock:
    """Exclusive per-account lock (flock on .amp/<acct>/.amp.lock) around EVERY real `amp` call for that account. Amp refresh tokens are
    single-use and rotate: two amp processes refreshing the same login at once can burn the session. Each acquisition opens its own fd,
    so threads of this daemon and separate CLI processes serialize alike. No credential dir for the account -> nothing to protect -> no lock.
    Host pauses (wall-clock jumps) are not charged against the wait timeout, so a waiter is not dropped the moment the box resumes."""
    def __init__(self, acct, timeout=None, stop=None, op=""):
        self.acct, self.timeout, self.stop, self.op, self.fd, self.waited = acct, timeout, stop, op, None, 0.0
    def __enter__(self):
        d = os.path.join(AMP_CRED_ROOT, self.acct)
        if not os.path.isdir(d): return self
        if not amp_lock_needed(self.acct): return self
        timeout = self.timeout if self.timeout is not None else load_cfg()["amp_lock_wait_s"]
        fd = os.open(os.path.join(d, ".amp.lock"), os.O_RDWR | os.O_CREAT, 0o600); t0 = time.time(); last = t0
        while True:
            try: fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB); break
            except OSError:
                now = time.time()
                t0 = _adjust_wait_start_for_pause(t0, last, now); last = now
                if now - t0 > timeout or (self.stop is not None and self.stop.is_set()):
                    os.close(fd); raise LockTimeout(f"amp lock for {self.acct} busy > {timeout}s ({self.op})")
                time.sleep(0.05)
        self.fd = fd; self.waited = time.time() - t0
        if self.waited > 2: log("amp_lock_wait", account=self.acct, op=self.op, waited_s=round(self.waited, 1))
        return self
    def release(self):
        if self.fd is not None:
            try: fcntl.flock(self.fd, fcntl.LOCK_UN)
            finally: os.close(self.fd); self.fd = None
    def __exit__(self, *a): self.release()


class NoLock:
    def __enter__(self): return self
    def __exit__(self, *a): pass


def login_flagged(acct): return os.path.exists(p(f"login-expired.{acct}"))


def amp(acct, args, timeout=90, cwd=None, probe=False, lock=True):
    """-> (rc, stdout, stderr). Never logs argv bodies that could hold prompts. Holds the per-account amp lock for the whole call.
    While the account's login is flagged expired, amp is NOT invoked (a dead login only gets re-probed, at most once a minute).
    The timeout is wall-clock (time.time), not monotonic: after a host pause a stale child is killed immediately so it cannot hold the account lock."""
    if not probe and login_flagged(acct):
        if now_ts() - float(kv_get("probe:" + acct, 0) or 0) > 60:
            kv_set("probe:" + acct, now_ts()); check_login(acct)
        if login_flagged(acct):
            return 1, "", "Error: Session expired and could not be refreshed (login-expired flag set; amp not invoked until re-login)"
    try:
        with (acct_lock(acct, op=" ".join(args[:2])) if lock else NoLock()):   # lock=False: giant lane under API-key auth only (see giant_lock)
            proc = subprocess.Popen([AMP_BIN] + args, env=amp_env(acct), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    stdin=subprocess.DEVNULL, text=True, cwd=cwd or "/tmp")
            box = {}
            def _read():
                try:
                    box["out"], box["err"] = proc.communicate()
                    box["rc"] = proc.returncode
                except Exception as e:
                    box["exc"] = e
            th = threading.Thread(target=_read, daemon=True, name="amp-wait")
            th.start()
            t0 = time.time()
            while th.is_alive():
                if time.time() - t0 > timeout:
                    proc.kill()
                    th.join(5)
                    return 124, "", "timeout"
                th.join(0.5)
            if "exc" in box:
                raise box["exc"]
            return box.get("rc", proc.returncode), box.get("out") or "", box.get("err") or ""
    except LockTimeout as e:
        return 125, "", str(e)
    except OSError as e:
        return 127, "", str(e)


def spawn_locked(acct, argv, ready=None, ready_s=30, stop=None, op="spawn", **popen):
    """Start a long-running amp process while holding the account lock, and release it once the process is up (first output, exit,
    or ready_s): the auth/refresh window is serialized with every other amp call. A refresh later in the process's life is not covered."""
    with acct_lock(acct, stop=stop, op=op):
        proc = subprocess.Popen(argv, env=amp_env(acct), stdin=subprocess.DEVNULL, **popen)
        t0 = time.time()
        while proc.poll() is None and time.time() - t0 < ready_s and not (stop is not None and stop.is_set()):
            if ready and ready(proc): break
            time.sleep(0.1)
    return proc


AUTH_RE = re.compile(r"not (logged|signed) in|log ?in required|unauthori[sz]ed|\b401\b|invalid (token|credentials)|session expired|please (log|sign) ?in", re.I)
TID_RE = re.compile(r"T-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)

def parse_tid(s):
    m = TID_RE.search(s or "")
    if not m: sys.exit(f"cannot find a thread id (T-...) in {s!r}")
    return m.group(0)


def text_of(msg):
    out = []
    for b in msg.get("content") or []:
        if isinstance(b, dict) and b.get("type") == "text" and b.get("text"): out.append(b["text"])
    return "\n".join(out).strip()


def snapshot(acct, tid, timeout=90, lock=True):
    """Export a thread and classify it. -> dict or {'error': ...}"""
    rc, out, err = amp(acct, ["threads", "export", tid], timeout=timeout, lock=lock)
    if rc != 0:
        return {"error": (err or out or f"rc={rc}").strip()[:200], "auth": bool(AUTH_RE.search((err or "") + (out or "")))}
    try: d = json.loads(out)
    except ValueError: return {"error": "bad json from export"}
    meta = d.get("meta") or {}
    las = meta.get("lastKnownAgentState") or {}
    msgs = d.get("messages") or []
    last = msgs[-1] if msgs else {}
    asst = next((m for m in reversed(msgs) if m.get("role") == "assistant" and text_of(m)), None)
    lastasst = next((m for m in reversed(msgs) if m.get("role") == "assistant"), None)
    st = (las.get("state") or "").lower() or None
    mid = las.get("messageID") or last.get("messageId")
    stype = ((lastasst or {}).get("state") or {}).get("type")
    stop = ((lastasst or {}).get("state") or {}).get("stopReason")
    if st in ("working", "streaming", "tool_use", "running_tools", "compacting"): norm = "working"
    elif st == "awaiting_approval": norm = "waiting"
    elif st == "error" or (st == "idle" and (stype in ("error", "cancelled") or stop in ("error", "cancelled"))): norm = "errored"
    elif st == "idle": norm = "finished"
    else: norm = "unknown"
    return {"tid": tid, "title": d.get("title") or "", "state": norm, "raw_state": st, "msg_id": mid, "stype": stype, "stop": stop,
            "activity": las.get("updatedAt") or d.get("updatedAt"), "nmsgs": len(msgs),
            "text": (text_of(asst) if asst else ""), "status_msg": ((meta.get("statusMessage") or {}).get("text") or ""),
            "executor": meta.get("executorType"), "archived": bool(d.get("archived")) or bool(meta.get("deleted"))}


def trim(s, n):
    s = re.sub(r"\s+", " ", s or "").strip()
    return s if len(s) <= n else s[: n - 1] + "…"


def parse_iso_ts(s):
    try: return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception: return None


# ---------------------------------------------------------------- access rules
def al_load(): return jload(p("allowlist.json"), DEFAULT_ALLOWLIST)

def lane_match(al, lane=None, title=None, tid=None):
    if tid and tid in al.get("thread_ids", []): return f"thread id {tid} is allowlisted"
    for ln in al.get("lanes", []):
        if lane and lane.lower() in ln["name"].lower() and len(lane) >= 4: return f"lane '{ln['name']}'"
        if title and any(k.lower() in title.lower() for k in ln.get("keywords", [])): return f"title matches lane '{ln['name']}'"
    return None


SELFREG_MIN_REASON = 12   # characters; a real one-line reason, not "x"
SELFREG_PREFIX = "self-registered"


def selfreg_min_reason(cfg=None):
    """Return the configured minimum reason length, or zero when the check is disabled."""
    cfg = cfg or load_cfg()
    policy = cfg.get("policy") if isinstance(cfg.get("policy"), dict) else {}
    alias = POLICY_ALIASES["selfreg_min_reason_chars"]
    if "selfreg_min_reason_chars" in policy:
        value = policy["selfreg_min_reason_chars"]
    elif alias in policy:
        warnings.warn(f"policy key {alias!r} is deprecated; use policy.selfreg_min_reason_chars", DeprecationWarning, stacklevel=2)
        value = policy[alias]
    elif "selfreg_min_reason_chars" in cfg:
        warnings.warn("top-level policy key 'selfreg_min_reason_chars' is deprecated; use policy.selfreg_min_reason_chars", DeprecationWarning, stacklevel=2)
        value = cfg["selfreg_min_reason_chars"]
    elif alias in cfg:
        warnings.warn(f"top-level policy key {alias!r} is deprecated; use policy.selfreg_min_reason_chars", DeprecationWarning, stacklevel=2)
        value = cfg[alias]
    else:
        value = SELFREG_MIN_REASON
    return _coerce_selfreg_min_reason(value)


def handoff_bot(cfg=None):
    return str((cfg or load_cfg()).get("handoff_bot") or "").strip()


def owner_label(cfg=None):
    return str((cfg or load_cfg()).get("owner_label") or "Owner").strip() or "Owner"


def selfreg_hint(by, action, tid=None, acct=None):
    """Print a rerun hint for a refused generic start or continue."""
    tgt = f"--thread {tid} " if tid else f"--account {acct or bot_login(by) or '<account>'} "
    minimum = selfreg_min_reason()
    return ("To self-register this thread, rerun the same command with a one-line reason, for example: "
            f"python3 {ROOT}/scripts/amp_watch.py {action} --by '{by}' {tgt}--prompt-file <F> {'--queue|--steer ' if action == 'continue' else ''}--reason \"<why this thread, what goal>\" "
            + (f"(at least {minimum} characters). " if minimum else "")
            + "The thread is added to the allowlist with your reason, and the configured handoff caller gets an FYI. "
            "Do not edit allowlist.json or use the raw Amp CLI to bypass this check.")


def _selfreg_or_allowlist(by, acct, action, title, tid, lane, reason):
    why = lane_match(al_load(), lane, title, tid)
    if why: return True, f"allowlist: {why}"
    if reason:
        if not resolve_agent(load_cfg(), by):
            return False, (f"--by {by!r} is not in roster; only configured callers can self-register. Use the exact caller name.")
        minimum = selfreg_min_reason()
        if len(reason) < minimum:
            return False, f"--reason is too short; give one real line (at least {minimum} characters) saying why this thread and what goal. " + selfreg_hint(by, action, tid, acct)
        return True, f"{SELFREG_PREFIX}: {reason}"
    return False, "This thread is not on the allowlist yet. " + selfreg_hint(by, action, tid, acct)


def owner_ok_match(owner_ok, cfg=None):
    """Return true only when the supplied value exactly matches configured owner_ok."""
    cfg = cfg or load_cfg()
    want = str(cfg.get("owner_ok", "") or "").strip()
    got = owner_ok.strip() if isinstance(owner_ok, str) else ""
    if not want or not got or len(got) != len(want):
        return False
    return hmac.compare_digest(got, want)


def admin_caller(by, cfg=None):
    """Return true when the caller is in the configured administrator list."""
    cfg = cfg or load_cfg()
    admins = {slug(x) for x in (cfg.get("admin_callers") or []) if slug(x)}
    return slug(by) in admins


def space_label_permission(by, tid=None, action="continue", cfg=None):
    """Return whether *by* may add a configured space label to a local thread.

    Administrators may label any thread.  Other callers may label threads they
    started or locally subscribe to.  A starter is recorded when ``start``
    finishes, so a later label operation does not trust a caller supplied note.
    """
    if admin_caller(by, cfg):
        return True, "configured administrator"
    if action == "start":
        return True, "starter owner"
    if tid:
        rows = db().execute("SELECT bot, bot_slug FROM subs WHERE thread_id=?", (tid,)).fetchall()
        if any(slug(row["bot_slug"] or row["bot"]) == slug(by) for row in rows):
            return True, "local subscribed owner"
        row = db().execute("SELECT 1 FROM threads WHERE thread_id=? AND starter_bot=? LIMIT 1", (tid, slug(by))).fetchone()
        if row:
            return True, "recorded starter owner"
    return False, "space labels require a configured administrator or the local subscribed/starter owner"


def _permission_rule_matches(rule, by):
    name = slug(by)
    exact = slug(rule.get("bot"))
    prefix = slug(rule.get("bot_prefix"))
    return bool((exact and name == exact) or (prefix and name.startswith(prefix)))


def _permission_accounts(rule):
    values = rule.get("accounts", "*")
    if values == "*" or values is None:
        return None
    if isinstance(values, str):
        values = [values]
    return {account_slug(x) for x in values if account_slug(x)}


def _permission_mode(rule):
    return str(rule.get("mode") or "").strip().lower()


def check_access(by, acct, action, title=None, tid=None, lane=None, owner_ok=None, reason=None):
    """Evaluate the ordered config permission rules for a start or continue."""
    cfg = load_cfg()
    reason = (reason or "").strip() or None
    configured = {account_slug(value) for value in cfg_accounts(cfg)}
    if account_slug(acct) not in configured:
        return False, f"{acct} is not a configured account"
    mapped = bot_login(by)
    if mapped and account_slug(acct) != account_slug(mapped):
        return False, f"{by} may only use the {mapped} account"
    owner_granted = owner_ok_match(owner_ok, cfg)
    for rule in cfg.get("permissions") or []:
        if not isinstance(rule, dict) or not _permission_rule_matches(rule, by):
            continue
        accounts = _permission_accounts(rule)
        if accounts is not None and account_slug(acct) not in accounts:
            continue
        mode = _permission_mode(rule)
        if mode == "allow":
            return True, "permission allow"
        if mode == "allowlist":
            match = lane_match(al_load(), lane, title, tid)
            if match:
                return True, f"allowlist: {match}"
            if account_slug(acct) in selfreg_accounts():
                return _selfreg_or_allowlist(by, acct, action, title, tid, lane, reason)
            return False, "permission allowlist requires a matching lane or thread id"
        if mode == "owner_ok_only":
            return (True, f"{owner_label(cfg)} approval matched") if owner_granted else (False, f"{owner_label(cfg)} approval required")
        if owner_granted:
            return True, f"{owner_label(cfg)} approval matched for unknown permission mode"
        return False, f"unknown permission mode {mode!r}"
    if owner_granted:
        return True, f"{owner_label(cfg)} approval matched"
    return False, f"{by} has no matching permission rule; supply the exact configured owner approval"


def enforce_mapped_login(by, acct, action):
    """If --by is in bot_logins, refuse any other Amp login before an amp call. -> mapped login or None."""
    mapped = bot_login(by) if by else None
    if mapped and acct and account_slug(acct) != account_slug(mapped):
        refuse(by, action, acct, f"{by} may only use the {mapped} account")
    return mapped


def owner_ok_arg(args):
    """Read the canonical owner approval argument."""
    return getattr(args, "owner_ok", None)


# ---------------------------------------------------------------- subscriptions
def detect_account(tid, by=None):
    """Find which login can read tid. A named bot that has a bot_logins entry is probed on that login only."""
    acct, snap, _errors = detect_account_result(tid, by)
    return acct, snap


def detect_account_result(tid, by=None):
    """Probe eligible accounts and retain failures for callers that need diagnostics."""
    mapped = bot_login(by) if by else None
    if mapped:
        order = [configured_account(mapped)]
    else:
        seen, order = [], []
        for a in list(reversed(cfg_accounts())):
            if a in seen: continue
            seen.append(a); order.append(a)
    errors = []
    for a in order:
        s = snapshot(a, tid)
        if s and "error" not in s: return a, s, errors
        errors.append((a, s or {"error": "empty snapshot"}))
    return None, None, errors


def find_account(tid):
    r = db().execute("SELECT account FROM subs WHERE thread_id=? LIMIT 1", (tid,)).fetchone() or \
        db().execute("SELECT account FROM threads WHERE thread_id=?", (tid,)).fetchone()
    return r["account"] if r else None


def terminal_key(s):
    return f"{s['tid']}|{s['state']}|{s['msg_id']}" if s["state"] in ("finished", "errored", "waiting") else None


def upsert_thread(acct, s, working=None, top_updated=None, title=None, url=None):
    c = db()
    row = c.execute("SELECT thread_id FROM threads WHERE thread_id=?", (s["tid"],)).fetchone()
    vals = dict(account=acct, title=s["title"] or title, url=url or f"https://ampcode.com/threads/{s['tid']}", state=s["state"],
                last_activity=s["activity"], last_msg_id=s["msg_id"], last_eval_at=now_ts(), last_text=s["text"][:1500], errors=0,
                nmsgs=s.get("nmsgs"))
    if "archived" in s: vals["archived"] = 1 if s["archived"] else 0
    if row:
        sets = ", ".join(f"{k}=?" for k in vals)
        c.execute(f"UPDATE threads SET {sets} WHERE thread_id=?", list(vals.values()) + [s["tid"]])
    else:
        c.execute("INSERT INTO threads(thread_id," + ",".join(vals) + ") VALUES(?," + ",".join("?" * len(vals)) + ")", [s["tid"]] + list(vals.values()))
    if working is not None: c.execute("UPDATE threads SET working=? WHERE thread_id=?", (1 if working else 0, s["tid"]))
    if top_updated: c.execute("UPDATE threads SET top_updated=? WHERE thread_id=?", (top_updated, s["tid"]))


def cmd_subscribe(a):
    tid = parse_tid(a.thread)
    enforce_mapped_login(a.by, getattr(a, "account", None), "subscribe")
    acct = configured_account(a.account or find_account(tid))
    enforce_mapped_login(a.by, acct, "subscribe")
    s = None
    if acct: s = snapshot(acct, tid); s = None if "error" in s else s
    if not s: acct, s = detect_account(tid, a.by) if not a.account else (configured_account(a.account), None)
    if not s: sys.exit(f"cannot read {tid} on {'account ' + a.account if a.account else 'any account'}; is the thread id right?")
    bk = terminal_key(s)
    goal = getattr(a, "goal", None); sm = getattr(a, "stall_minutes", None)
    if sm is not None and sm < 1: sys.exit("--stall-minutes must be >= 1")
    ex_bot = db().execute("SELECT bot, bot_slug FROM subs WHERE thread_id=? AND bot_slug=? ORDER BY id LIMIT 1", (tid, slug(a.by))).fetchone()
    sub_bot = ex_bot["bot"] if ex_bot else a.by
    db().execute("INSERT INTO subs(thread_id,account,bot,bot_slug,once,note,baseline_key,created_at,goal,stall_min) VALUES(?,?,?,?,?,?,?,?,?,?) "
                 "ON CONFLICT(thread_id,bot) DO UPDATE SET account=excluded.account, once=excluded.once, note=COALESCE(excluded.note, subs.note), "
                 "bot_slug=excluded.bot_slug, baseline_key=excluded.baseline_key, goal=COALESCE(excluded.goal, subs.goal), stall_min=COALESCE(excluded.stall_min, subs.stall_min), "
                 "closed_at=NULL, closed_reason=NULL",
                 (tid, acct, sub_bot, slug(sub_bot), 1 if a.once else 0, a.note, bk, iso(), goal, sm))
    upsert_thread(acct, s, working=(s["state"] == "working"))
    r = db().execute("SELECT goal, stall_min FROM subs WHERE thread_id=? AND bot=?", (tid, sub_bot)).fetchone()
    sw = subscribe_wake(tid, sub_bot) if (bk and getattr(a, "immediate", True)) else None
    log("subscribe", thread=tid, account=acct, by=a.by, state=s["state"], once=bool(a.once), goal=r["goal"], stall_min=r["stall_min"], subscribe_wake=sw)
    print(f"subscribed {a.by} to {tid} on {acct}: {trim(s['title'], 60)!r} now {s['state']}"
          + (f"; goal {r['goal']!r}" if r["goal"] else "")
          + (f"; stall after {r['stall_min']} min idle" if r["stall_min"] else "")
          + (f". ALREADY {s['state'].upper()} BEFORE YOU SUBSCRIBED: no wake comes for this turn. READ IT NOW (amp_watch.py read --thread {tid}) AND ACT IN THIS TURN"
             + {"queued": " (a must-act wake for it is also queued to you now)",
                "skip:stall-scan-covers": " (it is past its stall threshold, so a STALLED must-act wake follows within ~1 min)"}.get(sw or "", "")
             + "; later changes wake you as usual" if bk else "")
          + ("" if a.once else ". Open until archived or `amp_watch.py done`; idle past the stall threshold = STALLED must-act wake"))


def cmd_unsubscribe(a):
    tid = parse_tid(a.thread)
    c = db()
    existing = c.execute("SELECT bot FROM subs WHERE thread_id=? AND bot_slug=? ORDER BY id LIMIT 1", (tid, slug(a.by))).fetchone()
    stored_bot = existing["bot"] if existing else a.by
    n = c.execute("DELETE FROM subs WHERE thread_id=? AND bot_slug=?", (tid, slug(a.by))).rowcount
    c.execute("UPDATE outbox SET status='cancelled' WHERE thread_id=? AND bot=? AND status='pending'", (tid, stored_bot))
    c.execute("UPDATE stalls SET resolved_ts=?, resolution='unsubscribed', recheck_ts=NULL WHERE thread_id=? AND bot=? AND resolved_ts IS NULL", (now_ts(), tid, stored_bot))
    log("unsubscribe", thread=tid, by=a.by, removed=n)
    print(f"unsubscribed {a.by} from {tid}" if n else f"{a.by} was not subscribed to {tid}")


def cmd_list(a):
    q = "SELECT s.*, t.title, t.state, t.working, t.last_activity, t.archived FROM subs s LEFT JOIN threads t ON t.thread_id=s.thread_id"
    rows = db().execute(q + (" WHERE s.bot_slug=?" if a.by else "") + " ORDER BY s.created_at", (slug(a.by),) if a.by else ()).fetchall()
    if a.json:
        print(json.dumps([dict(r) for r in rows], indent=1, ensure_ascii=False)); return
    if not rows: print("no subscriptions"); return
    for r in rows:
        op = "closed" if r["closed_at"] else ("archived" if r["archived"] else "open")
        age = _age_min(r["last_activity"])
        print(f"{r['bot']:<26} {r['account']:<8} {r['thread_id']} {('working' if r['working'] else (r['state'] or '?')):<9} {op:<8} "
              f"{(_fmt_age(age) if age is not None else '?'):>6} {trim(r['title'] or '', 50)}" + (" [once]" if r["once"] else "")
              + (f" goal={trim(r['goal'], 40)!r}" if r["goal"] else ""))


# ---------------------------------------------------------------- spaces
SPACE_SEARCH_LIMIT = 100


def _space_search_rows(value):
    """Extract thread rows from the JSON shapes emitted by Amp CLI versions."""
    if isinstance(value, list):
        return value
    if not isinstance(value, dict):
        return []
    for key in ("threads", "results", "items", "data"):
        rows = value.get(key)
        if isinstance(rows, list):
            return rows
    return []


def _space_thread(row, account, bot=None):
    if not isinstance(row, dict):
        return None
    nested = row.get("thread")
    if isinstance(nested, dict):
        row = {**nested, **{k: v for k, v in row.items() if k != "thread"}}
    tid = row.get("id") or row.get("threadId") or row.get("thread_id") or row.get("thread")
    if not tid:
        return None
    tid = str(tid)
    title = row.get("title") or row.get("name") or ""
    updated = row.get("updated") or row.get("updatedAt") or row.get("lastUpdated") or row.get("modifiedAt") or ""
    url = row.get("url") or row.get("threadUrl") or f"https://ampcode.com/threads/{tid}"
    metadata = row.get("metadata") if isinstance(row.get("metadata"), dict) else {}
    owner = row.get("ownerBot") or row.get("owner_bot") or row.get("bot") or row.get("owner") or metadata.get("ownerBot") or metadata.get("owner") or bot or ""
    if isinstance(owner, dict):
        owner = owner.get("name") or owner.get("label") or owner.get("bot") or owner.get("id") or ""
    return {"id": tid, "title": str(title), "updated": str(updated), "url": str(url), "owner_bot": str(owner), "account": account}


def _space_cache_path():
    return p("space-search-cache.json")


def _load_space_cache():
    value = jload(_space_cache_path(), {})
    return value if isinstance(value, dict) else {}


def _save_space_cache(value):
    try:
        os.makedirs(STATE, exist_ok=True)
        jsave(_space_cache_path(), value)
    except OSError:
        pass


def _record_space_cache(space, account, tid):
    """Keep a successful local label in the existing search cache."""
    cache = _load_space_cache()
    entry = cache.get(space["slug"])
    legacy_rows = entry if isinstance(entry, list) else None
    if not isinstance(entry, dict):
        entry = {}
    accounts = entry.get("accounts")
    if not isinstance(accounts, dict):
        accounts = {}
    rows = accounts.get(account_slug(account))
    if not isinstance(rows, list):
        rows = legacy_rows or []
    if not any(isinstance(row, dict) and row.get("id") == tid for row in rows):
        rows.append({"id": tid, "title": "", "updated": iso(), "url": f"https://ampcode.com/threads/{tid}", "owner_bot": ""})
    accounts[account_slug(account)] = rows
    entry["accounts"] = accounts
    cache[space["slug"]] = entry
    _save_space_cache(cache)


def space_search(space, account=None, cfg=None):
    """Search current and legacy labels across accounts, with cache fallback on failure.

    ``space-<slug>`` is the applied label. ``space:<slug>`` is read-only
    migration compatibility and is never sent to Amp as a label mutation.
    """
    cfg = load_cfg() if cfg is None else cfg
    accts = [configured_account(account, cfg)] if account else cfg_accounts(cfg)
    for acct in accts:
        if account_slug(acct) not in {account_slug(x) for x in cfg_accounts(cfg)}:
            raise ValueError(f"{acct} is not a configured account")
    rows, errors, cache, by_account, failed_accounts = [], [], _load_space_cache(), {}, []
    cache_key = space["slug"]
    cached_entry = cache.get(cache_key)
    if isinstance(cached_entry, dict) and isinstance(cached_entry.get("accounts"), dict):
        cached_by_account = cached_entry["accounts"]
    else:
        cached_by_account = {}
    for acct in accts:
        account_rows = []
        current_ok = False
        current_error = ""
        current_query = f"label:{space['label']}"
        rc, out, err = amp(acct, ["threads", "search", current_query, "--json", "--limit", str(SPACE_SEARCH_LIMIT)], timeout=90)
        if rc == 0:
            try:
                decoded = json.loads(out)
                account_rows.extend(item for item in (_space_thread(row, acct) for row in _space_search_rows(decoded)) if item)
                current_ok = True
            except (ValueError, TypeError) as exc:
                current_error = f"bad json: {exc}"
        else:
            current_error = (err or out or f"rc={rc}").strip()[:200]

        legacy_ok = False
        legacy_error = ""
        legacy_query = f"label:space:{space['slug']}"
        rc, out, err = amp(acct, ["threads", "search", legacy_query, "--json", "--limit", str(SPACE_SEARCH_LIMIT)], timeout=90)
        if rc == 0:
            try:
                decoded = json.loads(out)
                account_rows.extend(item for item in (_space_thread(row, acct) for row in _space_search_rows(decoded)) if item)
                legacy_ok = True
            except (ValueError, TypeError) as exc:
                legacy_error = f"bad json: {exc}"
        else:
            legacy_error = (err or out or f"rc={rc}").strip()[:200]

        # A successful current-label search is sufficient even when the old
        # compatibility read is empty or unavailable. If current fails but
        # legacy succeeds, retain the current error for operator visibility.
        if not current_ok and current_error and legacy_ok:
            errors.append((acct, f"current label search failed: {current_error}"))
        elif not current_ok and not legacy_ok:
            detail = f"current: {current_error or 'failed'}; legacy: {legacy_error or 'failed'}"
            errors.append((acct, detail[:300]))
            failed_accounts.append(acct)
        if current_ok or legacy_ok:
            by_account[account_slug(acct)] = account_rows
            rows.extend(account_rows)
    if not errors:
        cache[cache_key] = {"accounts": by_account}
        _save_space_cache(cache)
    else:
        # Search remains authoritative. Cache is consulted only for accounts
        # whose search failed, and only when no current row has that id.
        legacy_cached = cached_entry if isinstance(cached_entry, list) and len(accts) == 1 else []
        known = {r["id"] for r in rows}
        for failed_acct in failed_accounts:
            cached = cached_by_account.get(account_slug(failed_acct), legacy_cached)
            if not isinstance(cached, list):
                continue
            for item in cached:
                normalized = _space_thread(item, failed_acct) if isinstance(item, dict) else None
                if normalized and normalized["id"] not in known:
                    rows.append(normalized); known.add(normalized["id"])
    dedup = {}
    for row in rows:
        old = dedup.get(row["id"])
        if old is None or (row.get("updated") or "") > (old.get("updated") or ""):
            dedup[row["id"]] = row
    return list(dedup.values()), errors


def _space_display_rows(rows):
    return [{k: row.get(k, "") for k in ("title", "id", "updated", "url", "owner_bot")} for row in rows]


def cmd_spaces(a):
    cfg = load_cfg()
    try:
        spaces = configured_spaces(cfg)
    except ValueError as exc:
        sys.exit(str(exc))
    action = getattr(a, "action", "list") or "list"
    if action == "label":
        return cmd_space_label(a)
    if action == "threads":
        requested = getattr(a, "space", None) or getattr(a, "target", None)
        if not requested:
            sys.exit("spaces threads needs --space <configured slug, id, or URL>")
        space = space_for_arg(requested, cfg)
        try:
            rows, errors = space_search(space, getattr(a, "account", None), cfg)
        except ValueError as exc:
            sys.exit(str(exc))
        if errors and not rows:
            sys.exit("space search failed: " + "; ".join(f"{acct}: {detail}" for acct, detail in errors))
        if getattr(a, "json", False):
            print(json.dumps(_space_display_rows(rows), indent=1, ensure_ascii=False)); return
        for row in rows:
            print(f"{row['title'] or '(untitled)'}\t{row['id']}\t{row['updated']}\t{row['url']}\t{row['owner_bot']}")
        return
    if action != "list":
        sys.exit(f"unknown spaces action {action!r}")
    selected = spaces.values()
    if getattr(a, "space", None):
        selected = [space_for_arg(a.space, cfg)]
    output = []
    for space in selected:
        try:
            rows, errors = space_search(space, getattr(a, "account", None), cfg)
        except ValueError as exc:
            sys.exit(str(exc))
        output.append({"slug": space["slug"], "id": space["id"], "url": space["url"], "project": space["project"],
                       "count": len(rows), "search_errors": [detail for _, detail in errors]})
    if getattr(a, "json", False):
        print(json.dumps(output, indent=1, ensure_ascii=False)); return
    if not output:
        print("no configured spaces"); return
    for item in output:
        suffix = " (search fallback)" if item["search_errors"] else ""
        print(f"{item['slug']}: {item['count']} thread(s){suffix}")


# ---------------------------------------------------------------- events / outbox
def emit_event(kind, s, acct, src, line=None):
    """Insert once per thread+state transition (UNIQUE key), fan out to subscribers. -> True if new."""
    key = f"{s['tid']}|{kind}|{s['msg_id']}"
    c = db()
    cfg = load_cfg()
    title = s["title"] or s["tid"]
    line = line or {"finished": f"finished ({s['nmsgs']} msgs)", "errored": f"errored/cancelled (stop={s['stop'] or s['raw_state']})",
                    "waiting": "waiting on user input/approval"}.get(kind, kind)
    c.execute("BEGIN IMMEDIATE")
    try:
        act_ts = None if kind == "stuck" else parse_iso_ts(s.get("activity") or "")
        cur = c.execute("INSERT OR IGNORE INTO events(key,thread_id,account,kind,title,line,last_text,source,created_at,created_ts,activity_ts) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                        (key, s["tid"], acct, kind, title, line, trim(s["text"], cfg["msg_max"]), src, iso(), now_ts(), act_ts))
        if cur.rowcount == 0:
            c.execute("COMMIT"); stat("dedupe"); log("dedupe", key=key, kind=kind, thread=s["tid"], account=acct, source=src); return False
        eid = cur.lastrowid
        subs = c.execute("SELECT * FROM subs WHERE thread_id=?", (s["tid"],)).fetchall()
        fan = []
        for sub in subs:
            if sub["baseline_key"] == key: continue
            last = c.execute("SELECT MAX(delivered_ts) m FROM outbox WHERE thread_id=? AND bot=? AND status='delivered'", (s["tid"], sub["bot"])).fetchone()["m"]
            nb = max(now_ts(), (last or 0) + cfg["flap_gap_s"])   # flapping thread: hold, never drop
            if nb - now_ts() > 1: log("flap_hold", thread=s["tid"], bot=sub["bot"], kind=kind, hold_s=int(nb - now_ts()))
            c.execute("INSERT OR IGNORE INTO outbox(event_id,bot,thread_id,status,created_ts,not_before) VALUES(?,?,?,'pending',?,?)",
                      (eid, sub["bot"], s["tid"], now_ts(), nb))
            fan.append(sub["bot"])
        c.execute("COMMIT")
    except Exception:
        c.execute("ROLLBACK"); raise
    stat("events")
    detect = (now_ts() - act_ts) if act_ts else None
    log("event", key=key, kind=kind, source=src, thread=s["tid"], account=acct, bots=fan, title=trim(title, 60),
        detect_lag_s=round(detect, 1) if detect is not None and detect >= 0 else None, level="warn" if kind in ("stuck", "errored") else "info")
    if kind == "stuck": log("stuck_detected", thread=s["tid"], account=acct, line=line, bots=fan)
    return True


STUCK_RETRY = {}  # tid -> (due_ts, attempts) re-eval when stream says done but export still says working
_retry_lock = threading.Lock()
# Export gate (fix for the Nov 20 export hammering): per-thread debounce + rate-limit backoff + coalescing.
EXPORT_GATE = {}   # tid -> {"next_ok": ts, "fails": n, "kind": "rl"|"err"|None, "noted": bool}
PENDING_EVAL = {}  # tid -> {"acct", "src", "done"}: triggers that arrived while the gate was closed (run when it opens)
GONE = set()       # threads currently absent from the top stream that we believed were working (one eval per absence)
_gate_lock = threading.Lock()
RATE_RE = re.compile(r"too many (full )?reads|try again in a (minute|moment)|rate.?limit|\b429\b", re.I)

def touch_heartbeat():
    try:
        tmp = p("heartbeat") + ".tmp"
        with open(tmp, "w") as f: f.write(str(int(now_ts())))
        os.replace(tmp, p("heartbeat"))     # atomic: the supervisor never reads an empty/partial file
    except OSError: pass


def gate_wait(tid):
    with _gate_lock:
        g = EXPORT_GATE.get(tid)
        return max(0.0, g["next_ok"] - now_ts()) if g else 0.0

def process_pending():
    """Tick: submit coalesced evaluations whose gate has opened (and that are not in flight). Finish events are only delayed, never dropped."""
    t = now_ts()
    with _gate_lock:
        due = [(tid, v) for tid, v in PENDING_EVAL.items()
               if tid not in INFLIGHT and (not EXPORT_GATE.get(tid) or EXPORT_GATE[tid]["next_ok"] <= t)]
        for tid, _ in due: PENDING_EVAL.pop(tid, None)
    for tid, v in due:
        evaluate(v["acct"], tid, "pending:" + v["src"], stream_says_done=v["done"], clear_working=v.get("clear", True))


# ---- export worker pool: `amp threads export` (20-50 s for huge threads) runs ONLY on these workers
INFLIGHT = {}      # tid -> Job : per-thread single-flight (a second trigger while one is running coalesces into PENDING_EVAL)
POOL = None        # {"queues": {acct: Queue}, "threads": [...]} once start_export_pool() ran; None = run inline (CLI, `once`, tests)

class Job:
    def __init__(self, acct, tid, src, done, clear, giant=False):
        self.acct, self.tid, self.src, self.done, self.clear, self.giant = acct, tid, src, done, clear, giant
        self.submitted = time.time(); self.ev = threading.Event(); self.res = None; self.new_event = False
    def wait(self, timeout=None):
        self.ev.wait(timeout); return self.res

def _settled(res):
    j = Job("", "", "", False, True); j.res = res; j.ev.set(); return j

def start_export_pool(stop, workers=None):
    """Normal lane: export_workers per account. Giant lane (Nov 24): ONE extra worker per account with its own bounded queue, used only for
    threads that are big or slow (is_giant), so a 60-240 s export never holds up the normal lane, the stream restarts or the tick."""
    global POOL
    cfg = load_cfg(); n = workers or cfg["export_workers"]
    qs = {a: queue.Queue(maxsize=cfg["export_queue_max"]) for a in cfg["accounts"]}
    gq = {a: queue.Queue(maxsize=cfg["giant_queue_max"]) for a in cfg["accounts"]}
    def worker(q):
        while not stop.is_set():
            try: job = q.get(timeout=1)
            except queue.Empty: continue
            _run_job(job)
    ths = []
    for a in qs:
        for i in range(n):
            t = threading.Thread(target=guarded(worker, f"export-{a}-{i}", stop), args=(qs[a],), daemon=True, name=f"export-{a}-{i}"); t.start(); ths.append(t)
        t = threading.Thread(target=guarded(worker, f"giant-{a}", stop), args=(gq[a],), daemon=True, name=f"giant-{a}"); t.start(); ths.append(t)
    POOL = {"queues": qs, "giant": gq, "threads": ths}
    return POOL

def pool_stats():
    with _gate_lock: infl = len(INFLIGHT); ginfl = sum(1 for j in INFLIGHT.values() if getattr(j, "giant", False))
    q = {a: x.qsize() for a, x in POOL["queues"].items()} if POOL else {}
    gq = {a: x.qsize() for a, x in (POOL.get("giant") or {}).items()} if POOL else {}
    return {"inflight": infl, "queued": q, "giant_inflight": ginfl, "giant_queued": gq}

def is_giant(tid, cfg=None):
    """Big (>= giant_msgs messages) or slow (last export >= giant_ms, or it timed out) -> giant lane. Unknown -> normal lane."""
    cfg = cfg or load_cfg()
    r = db().execute("SELECT nmsgs, export_ms FROM threads WHERE thread_id=?", (tid,)).fetchone()
    return bool(r and ((r["nmsgs"] or 0) >= cfg["giant_msgs"] or (r["export_ms"] or 0) >= cfg["giant_ms"]))

def giant_lock(acct, cfg=None):
    """Does a giant-lane export hold the account lock? The lock exists for single-use device-login refresh tokens; API keys do not rotate."""
    mode = (cfg or load_cfg()).get("giant_lock", "auto")
    if mode == "always": return True
    if mode == "never": return False
    return auth_mode(acct) != "api-key"

def _run_job(job):
    try: _eval_body(job)
    except Exception as e:
        job.res = "error"; log("tick_error", error=scrub(repr(e), 200), where="export-worker", thread=job.tid, tb=scrub(traceback.format_exc()[-600:], 600))
    finally:
        with _gate_lock:
            INFLIGHT.pop(job.tid, None)
            g = EXPORT_GATE.get(job.tid)
            if g and job.res == "ok": g["next_ok"] = max(g["next_ok"], now_ts() + load_cfg()["export_min_gap_s"])   # debounce from completion
        job.ev.set()

def evaluate(acct, tid, src, stream_says_done=False, clear_working=True):
    """Submit an export+classify for a thread. Never runs an export on the caller's thread when the pool is up.
    -> Job (job.wait() -> 'ok'|'error'|'rate_limited'|'coalesced'|'queue_full')."""
    cfg = load_cfg(); t = now_ts(); kind = None; first = None
    with _gate_lock:
        g = EXPORT_GATE.setdefault(tid, {"next_ok": 0, "fails": 0, "kind": None, "noted": False})
        if tid in INFLIGHT or t < g["next_ok"]:                         # single-flight / debounce / backoff: coalesce
            pe = PENDING_EVAL.setdefault(tid, {"acct": acct, "src": src, "done": False, "clear": True})
            pe["done"] = pe["done"] or stream_says_done; pe["clear"] = pe["clear"] and clear_working
            first = not g["noted"]; g["noted"] = True; wait = max(0.0, g["next_ok"] - t)
            kind = "inflight" if tid in INFLIGHT else (g["kind"] or "debounce")
        else:
            g["next_ok"] = t + cfg["export_min_gap_s"]; g["noted"] = False
            job = Job(acct, tid, src, stream_says_done, clear_working); INFLIGHT[tid] = job
    if first is not None:
        stat("coalesced")
        if first: log("export_coalesced", thread=tid, account=acct, source=src, wait_s=round(wait, 1), gate=kind)
        return _settled("coalesced")
    try: job.giant = is_giant(tid, cfg)
    except Exception: job.giant = False
    q = None
    if POOL: q = ((POOL.get("giant") or {}).get(acct) if job.giant else None) or POOL["queues"].get(acct)
    if q is None:                                                       # no pool (CLI/tests): inline
        _run_job(job); return job
    try: q.put_nowait(job)
    except queue.Full:
        with _gate_lock:
            INFLIGHT.pop(tid, None); EXPORT_GATE[tid]["next_ok"] = 0
            PENDING_EVAL.setdefault(tid, {"acct": acct, "src": src, "done": stream_says_done, "clear": clear_working})
        log("export_queue_full", level="warn", account=acct, thread=tid, depth=q.qsize(), lane="giant" if job.giant else "normal")
        job.res = "queue_full"; job.ev.set()
    return job

def _eval_body(job):
    acct, tid, src, stream_says_done, clear_working = job.acct, job.tid, job.src, job.done, job.clear
    cfg = load_cfg()
    wait_ms = int((time.time() - job.submitted) * 1000)
    g = EXPORT_GATE[tid]
    t0 = time.time()
    if job.giant: s = snapshot(acct, tid, timeout=cfg["giant_export_timeout_s"], lock=giant_lock(acct, cfg))
    else: s = snapshot(acct, tid)
    ms = int((time.time() - t0) * 1000); stat("exports")
    if "error" in s:
        stat("export_errors")
        err = scrub(s["error"], 200); rl = bool(RATE_RE.search(s["error"]))
        db().execute("UPDATE threads SET errors=errors+1 WHERE thread_id=?", (tid,))
        if s["error"] == "timeout":     # a timed-out export is slow by definition: the retry goes to the giant lane
            db().execute("UPDATE threads SET export_ms=MAX(COALESCE(export_ms,0),?) WHERE thread_id=?", (ms, tid))
        retry = True
        with _gate_lock:
            g["fails"] += 1; g["kind"] = "rl" if rl else "err"
            if rl: back = min(cfg["export_rl_backoff_max_s"], cfg["export_rl_backoff_s"] * 2 ** (g["fails"] - 1))
            else: back = min(cfg["export_err_backoff_max_s"], cfg["export_err_backoff_s"] * 2 ** (g["fails"] - 1))
            g["next_ok"] = now_ts() + back
            if s.get("auth"): retry = False
            if retry:
                pe = PENDING_EVAL.setdefault(tid, {"acct": acct, "src": src, "done": stream_says_done, "clear": clear_working}); pe["done"] |= stream_says_done
            fails = g["fails"]
        if rl: stat("rate_limited")
        log("export_error", thread=tid, account=acct, source=src, error=err, ms=ms, wait_ms=wait_ms, rate_limited=rl, consecutive=fails, backoff_s=int(back),
            level="error" if s.get("auth") else "warn")
        if s.get("auth"): mark_login(acct, False, s["error"])
        job.res = "rate_limited" if rl else "error"
        return
    with _gate_lock:
        g["fails"] = 0; g["kind"] = None
    log("export", thread=tid, account=acct, source=src, ms=ms, wait_ms=wait_ms, state=s["state"], msgs=s["nmsgs"], lane="giant" if job.giant else "normal")
    job.res = "ok"
    upsert_thread(acct, s, working=False if (clear_working and s["state"] in ("finished", "errored", "waiting")) else None)
    db().execute("UPDATE threads SET export_ms=? WHERE thread_id=?", (ms, tid))
    if s["state"] in ("finished", "errored", "waiting"):
        job.new_event = emit_event(s["state"], s, acct, src)
        with _retry_lock: STUCK_RETRY.pop(tid, None)
    elif s["state"] == "working":
        act = parse_iso_ts(s["activity"] or "")
        if act and now_ts() - act > cfg["stuck_min"] * 60:
            mins = int((now_ts() - act) / 60)
            job.new_event = emit_event("stuck", s, acct, src, line=f"no activity for {mins} min while 'working' (threshold {cfg['stuck_min']} min)")
        if stream_says_done:   # export lags the stream: re-check with exponential delay (10,20,40,80,160,300 s), at most 8 times
            with _retry_lock:
                n = STUCK_RETRY.get(tid, (0, 0))[1] + 1
                if n <= 8: STUCK_RETRY[tid] = (now_ts() + min(300, 10 * 2 ** (n - 1)), n)
                else:   # Nov 24 fix: the 9th try used to leave the old (already due) entry in place, so the tick re-exported the thread
                    STUCK_RETRY.pop(tid, None)   # bounded retry backoff (T-00000000-0000-4000-8000-000000000001). Reconcile + stuck-sweep take over.
                    log("stream_retry_exhausted", thread=tid, account=acct, attempts=n - 1)


def subscribed_ids(acct=None):
    q = "SELECT DISTINCT thread_id, account FROM subs" + (" WHERE account=?" if acct else "")
    return {r["thread_id"]: r["account"] for r in db().execute(q, (acct,) if acct else ())}


# ---------------------------------------------------------------- stream
def handle_stream(acct, threads):
    subs = subscribed_ids(acct)
    if not subs: return
    cur = {t.get("id"): t for t in threads if isinstance(t, dict)}
    for tid in subs:
        row = db().execute("SELECT * FROM threads WHERE thread_id=?", (tid,)).fetchone()
        t = cur.get(tid)
        if t is None:
            # Once per absence (GONE). The old code re-exported on EVERY stream line while a thread was absent and its row still
            # said working: that was the export hammering. Follow-ups come from STUCK_RETRY (backoff), the gate, and reconcile.
            if row and (row["working"] or row["state"] == "working") and tid not in GONE:
                GONE.add(tid)
                log("stream_disappeared", thread=tid, account=acct)
                evaluate(acct, tid, "stream", stream_says_done=True)
            continue
        GONE.discard(tid)
        working = bool(t.get("working"))
        tu = t.get("updatedAt")
        changed = row is None or bool(row["working"]) != working or (row["top_updated"] or "") != (tu or "")
        if not changed: continue
        was_working = bool(row and row["working"])
        db().execute("INSERT INTO threads(thread_id,account,title,url,working,top_updated,last_seen) VALUES(?,?,?,?,?,?,?) "
                     "ON CONFLICT(thread_id) DO UPDATE SET working=excluded.working, top_updated=excluded.top_updated, last_seen=excluded.last_seen, title=COALESCE(threads.title, excluded.title)",
                     (tid, acct, t.get("title"), t.get("url"), 1 if working else 0, tu, now_ts()))
        if row is not None and (now_ts() - (row["last_eval_at"] or 0) < 8) and working == was_working:
            continue
        evaluate(acct, tid, "stream", stream_says_done=(was_working and not working), clear_working=not working)


def set_stream(acct, **kw):
    c = db()
    c.execute("INSERT OR IGNORE INTO streams(account) VALUES(?)", (acct,))
    for k, v in kw.items(): c.execute(f"UPDATE streams SET {k}=? WHERE account=?", (v, acct))


LOGIN_SH = os.environ.get("AMP_LOGIN_SH", os.path.join(HERE, "amp_login.sh"))
DEVICE_URL_RE = re.compile(r"https://[^\s'\"]*ampcode\.com/auth/cli/device\?[^\s'\"]*user_code=[A-Za-z0-9_-]+")
def account_email(acct):
    values = _slugged_map(load_cfg().get("account_emails"))
    return str(values.get(account_slug(acct), acct))
def alert_file(acct): return p(f"ALERT-login-expired.{acct}")
def alert_marker(acct): return p(f"login-alert.{acct}.json")


def _start_device_login(acct):
    """Run `amp_login.sh <acct> start` once; -> device URL or None. The URL is a public sign-in link (not a secret); nothing else is kept."""
    try:
        r = subprocess.run(["bash", LOGIN_SH, acct, "start"], capture_output=True, text=True, timeout=75, stdin=subprocess.DEVNULL, cwd="/tmp")
        m = DEVICE_URL_RE.search((r.stdout or "") + "\n" + (r.stderr or ""))
        return m.group(0) if m else None
    except (subprocess.TimeoutExpired, OSError) as e:
        log("login_alert_error", account=acct, error=scrub(repr(e), 160)); return None


def login_alert(acct, detail=""):
    """Record an expired login, request a device link once, and notify handoff_bot."""
    cfg = load_cfg()
    timezone_label = str(cfg.get("timezone") or "UTC").strip() or "UTC"
    with open(p("login-alert.lock"), "a") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)
        t = now_ts()
        m = jload(alert_marker(acct), None)
        if not isinstance(m, dict):
            m = {"account": acct, "since": iso(), "since_ts": t, "login_tries": 0, "last_try_ts": 0, "url": None, "notified": None, "notify_tries": 0, "notify_ts": 0}
        if not m.get("url") and m["login_tries"] < 3 and t - m["last_try_ts"] >= 600:
            m["login_tries"] += 1; m["last_try_ts"] = t; jsave(alert_marker(acct), m)       # marker first: a crash mid-start cannot respawn it
            m["url"] = _start_device_login(acct)
            log("login_alert", account=acct, step="device_login", url=m["url"], attempt=m["login_tries"], detail=scrub(detail, 120))
        jsave(alert_marker(acct), m)
        url = m.get("url")
        with open(alert_file(acct), "w") as f:
            f.write(f"AMP LOGIN EXPIRED: {acct} account\nsince: {m['since']} ({timezone_label} time)\nupdated: {iso()}\n"
                    f"A fresh device login is needed: the account operator opens the link signed in as {account_email(acct)} and confirms the code.\n"
                    f"device link: {url or '(none yet: run  bash ' + LOGIN_SH + ' ' + acct + ' start )'}\n"
                    f"Cleared automatically once the login works again. Detail: {scrub(detail, 120)}\n")
        want = (m.get("notified") is None) or (m.get("notified") == "" and url)
        if want and m["notify_tries"] < 5 and t - m["notify_ts"] >= 120:
            m["notify_tries"] += 1; m["notify_ts"] = t
            msg = (f"Amp login expired for {acct}; device link: {url or 'unavailable (run: bash ' + LOGIN_SH + ' ' + acct + ' start)'}"
                   f" . Send it through the configured owner channel: open it signed in as {account_email(acct)} and confirm the code. (amp_watch login alert, {iso()})")
            wid = f"login-expired-{acct}-{int(m['since_ts'])}" + ("-link" if m.get("notified") == "" else "")
            target = handoff_bot()
            if not target:
                log("login_alert", account=acct, step="notify_handoff_skipped", reason="handoff_bot is empty", has_url=bool(url))
                jsave(alert_marker(acct), m)
                return m
            payload = {"type": "amp_watch.login_expired", "source": "amp_watch.py", "event_key": wid, "wake_id": wid, "bot": target, "account": acct,
                       "device_url": url, "at": iso(), "prompt": "AMP WATCH: " + msg, "summary": "AMP WATCH: " + msg}
            try:
                ok, _final, tr, det = transport_send(load_cfg(), target, payload)
            except Exception as e:
                ok, tr, det = False, "error", scrub(repr(e), 160)
            if ok: m["notified"] = url or ""
            log("login_alert" if ok else "login_alert_wake_failed", account=acct, step="notify_handoff", ok=ok, transport=tr, detail=det, has_url=bool(url), target=target)
            jsave(alert_marker(acct), m)
    return m


def login_alert_clear(acct):
    had = False
    for f in (alert_file(acct), alert_marker(acct)):
        if os.path.exists(f):
            had = True
            try: os.remove(f)
            except OSError: pass
    if had: log("login_alert_cleared", account=acct)
    return had


def login_alert_sweep():
    """No Amp calls: flagged account without marker -> alert; unflagged account with leftovers -> clear."""
    out = {}
    for acct in cfg_accounts():
        if login_flagged(acct):
            m = login_alert(acct, "flag present (sweep)"); out[acct] = "alert (link %s)" % ("yes" if m.get("url") else "no")
        elif os.path.exists(alert_file(acct)) or os.path.exists(alert_marker(acct)):
            login_alert_clear(acct); out[acct] = "cleared"
    return out


def mark_login(acct, ok, detail=""):
    f = p(f"login-expired.{acct}")
    if ok:
        if os.path.exists(f): os.remove(f); log("login_restored", account=acct)
        login_alert_clear(acct)
    else:
        if not os.path.exists(f):
            log("login_expired", account=acct, detail=detail[:160])
        jsave(f, {"account": acct, "since": iso(), "detail": detail[:160], "fix": f"fresh device login needed for {acct}: bash scripts/amp_login.sh {acct} start (see ALERT-login-expired.{acct})"})
        try: login_alert(acct, detail)
        except Exception as e: log("login_alert_error", account=acct, error=scrub(repr(e), 200))


def check_login(acct):
    rc, out, err = amp(acct, ["threads", "list", "--json", "--limit", "1"], timeout=60, probe=True)
    if rc == 0:
        mark_login(acct, True); return True
    if AUTH_RE.search((out or "") + (err or "")):
        mark_login(acct, False, (err or out).strip()[:160]); return False
    log("login_probe_inconclusive", account=acct, rc=rc, err=(err or "")[:120])
    return True


def stream_loop(acct, stop):
    cfg = load_cfg()
    fast_fails = 0; last_end = None
    while not stop.is_set():
        if login_flagged(acct):                 # dead login: do not respawn amp every few seconds; probe (under the lock) every 2 min
            if stop.wait(120): break
            check_login(acct); continue
        errf = open(p(f"stream-{acct}.err"), "w")
        try:
            proc = spawn_locked(acct, [AMP_BIN, "top", "--stream-jsonl"], stop=stop, op="stream-start",
                                ready=lambda pr: bool(select.select([pr.stdout.fileno()], [], [], 0)[0]),
                                stdout=subprocess.PIPE, stderr=errf, cwd="/tmp", start_new_session=True)
        except LockTimeout as e:
            errf.close(); log("stream_start_deferred", level="warn", account=acct, error=str(e)); stop.wait(10); continue
        started = now_ts()   # after the process is actually up (not before a lock wait / host pause)
        set_stream(acct, connected=1, pid=proc.pid, started_ts=started, last_line_ts=started)
        c = db(); c.execute("UPDATE streams SET restarts=restarts+1 WHERE account=?", (acct,))
        kv_set(f"tail:stream-{acct}.err", 0)
        n_conn = c.execute("SELECT restarts FROM streams WHERE account=?", (acct,)).fetchone()["restarts"]
        log("stream_start", account=acct, pid=proc.pid, connect_n=n_conn, down_s=round(started - last_end, 1) if last_end else None)
        buf = b""; last = now_ts(); reason = "exit"; lines_n = 0; recon_since = None
        fd = proc.stdout.fileno()
        try:
            while not stop.is_set():
                r, _, _ = select.select([fd], [], [], 5)
                if r:
                    chunk = os.read(fd, 1 << 20)
                    if not chunk: reason = "eof"; break
                    buf += chunk
                    while b"\n" in buf:
                        line, buf = buf.split(b"\n", 1)
                        if not line.strip(): continue
                        last = now_ts(); lines_n += 1; stat("stream_lines")
                        try: d = json.loads(line)
                        except ValueError: log("stream_badline", account=acct, head=line[:80].decode("utf-8", "replace")); continue
                        db().execute("UPDATE streams SET last_line_ts=?, lines=lines+1, connected=? WHERE account=?",
                                     (last, 0 if d.get("reconnecting") else 1, acct))
                        if d.get("reconnecting") and recon_since is None:
                            recon_since = last; log("stream_reconnecting", account=acct)
                        elif not d.get("reconnecting") and recon_since is not None:
                            log("stream_recovered", account=acct, down_s=round(last - recon_since, 1)); recon_since = None
                        try: handle_stream(acct, d.get("threads") or [])
                        except Exception as e: log("stream_handler_error", account=acct, error=scrub(repr(e), 200), tb=scrub(traceback.format_exc()[-500:], 500))
                elif proc.poll() is not None:
                    reason = "exited"; break
                if now_ts() - last > cfg["stream_quiet_s"]:
                    reason = "quiet_reconnect"; break
        finally:
            if proc.poll() is None:
                try: os.killpg(proc.pid, signal.SIGTERM)
                except OSError: pass
                try: proc.wait(5)
                except subprocess.TimeoutExpired:
                    try: os.killpg(proc.pid, signal.SIGKILL)
                    except OSError: pass
            errf.close()
        if stop.is_set(): break
        ingest_err(acct)
        try: err = scrub(open(p(f"stream-{acct}.err")).read()[-300:], 300)
        except OSError: err = ""
        last_end = now_ts()
        set_stream(acct, connected=0, last_error=f"{reason}: {err.strip()[:150]}")
        log("stream_end", account=acct, reason=reason, err=err.strip()[:150], uptime_s=round(last_end - started, 1), lines=lines_n,
            level="info" if reason == "quiet_reconnect" else "warn")
        if AUTH_RE.search(err): mark_login(acct, False, err.strip()[:160])
        fast_fails = fast_fails + 1 if now_ts() - started < 15 else 0
        stop.wait(min(60, 3 * (2 ** min(fast_fails, 5))) if reason != "quiet_reconnect" else 1)
        if fast_fails == 3: check_login(acct)


# ---------------------------------------------------------------- side logs, health, WAL
def tail_new(name, maxbytes=65536, final=False):
    """New complete lines appended to state/<name> since the last call (offset kept in kv; resets if the file shrank)."""
    path = p(name)
    try: size = os.path.getsize(path)
    except OSError: return []
    off = int(kv_get("tail:" + name, 0) or 0)
    if size < off: off = 0
    if size == off: return []
    with open(path, "rb") as fh: fh.seek(off); data = fh.read(maxbytes)
    nl = data.rfind(b"\n")
    chunk = data if (final and nl < 0) else (data[: nl + 1] if nl >= 0 else b"")
    if not chunk: return []
    kv_set("tail:" + name, off + len(chunk))
    return chunk.decode("utf-8", "replace").splitlines()


def ingest_err(acct, final=True):
    ls = [l for l in tail_new(f"stream-{acct}.err", final=final) if l.strip()]
    if ls: log("stream_stderr", account=acct, n=len(ls), text=scrub("\n".join(ls[-15:]), 800))


def ingest_side_logs():
    """Fold supervisor.log, daemon.out (tracebacks) and the streams' stderr into the structured log."""
    for ln in tail_new("supervisor.log"):
        m = re.match(r"(\d{4}-\d\d-\d\dT[\d:]+[+-]\d\d:\d\d)\s+(.*)", ln)
        ts, msg = (m.group(1), m.group(2)) if m else (None, ln)
        log("supervisor", level="warn" if re.search(r"stale|killing|exited|missing|fail", msg, re.I) else "info", ts_override=ts, msg=scrub(msg, 300))
    for ln in tail_new("daemon.out"):
        if ln.strip(): log("daemon_out", level="error" if re.search(r"Traceback|Error|Exception", ln) else "warn", msg=scrub(ln, 300))
    for acct in load_cfg()["accounts"]:
        ingest_err(acct, final=False)


def _fsize(path):
    try: return os.path.getsize(path)
    except OSError: return 0


def wal_checkpoint(reason="periodic"):
    """Checkpoint + truncate the SQLite WAL. Safe while live (waits only for in-flight writers, 5 s cap)."""
    c = db(); before = _fsize(p("amp-watch.db-wal"))
    try:
        c.execute("PRAGMA busy_timeout=5000")
        busy, logpg, ck = c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    except sqlite3.Error as e:
        log("wal_checkpoint_busy", reason=reason, error=repr(e)[:150], wal_before_kb=before // 1024); return None
    finally:
        c.execute("PRAGMA busy_timeout=60000")
    after = _fsize(p("amp-watch.db-wal"))
    if busy or before > 262144 or reason != "periodic":
        log("wal_checkpoint_busy" if busy else "wal_checkpoint", reason=reason, busy=busy, pages=ck, wal_before_kb=before // 1024, wal_after_kb=after // 1024)
    return after


T_START = time.time()

def health_snapshot(reason="periodic"):
    c = db(); t = now_ts(); rss = None
    try:
        for l in open("/proc/self/status"):
            if l.startswith("VmRSS:"): rss = round(int(l.split()[1]) / 1024, 1)
    except OSError: pass
    try: fds = len(os.listdir("/proc/self/fd"))
    except OSError: fds = None
    old = c.execute("SELECT MIN(created_ts) m, COUNT(*) n FROM outbox WHERE status IN ('pending','sending')").fetchone()
    open_threads = c.execute("SELECT COUNT(DISTINCT s.thread_id) n FROM subs s LEFT JOIN threads t ON t.thread_id=s.thread_id WHERE t.state IS NULL OR t.state IN ('working','unknown')").fetchone()["n"]
    streams = {r["account"]: {"connected": bool(r["connected"]), "last_line_age_s": int(t - r["last_line_ts"]) if r["last_line_ts"] else None, "restarts": r["restarts"]}
               for r in c.execute("SELECT * FROM streams")}
    with _stats_lock:
        delta = dict(STATS)
        for k in STATS: STATS[k] = 0
    with _gate_lock:
        gate = {"backing_off": sum(1 for g in EXPORT_GATE.values() if g["next_ok"] > t and g["kind"]), "pending": len(PENDING_EVAL), "gone": len(GONE)}
    log("health", reason=reason, rss_mb=rss, fds=fds, threads=threading.active_count(), uptime_s=int(time.time() - T_START),
        db_kb=_fsize(p("amp-watch.db")) // 1024, wal_kb=_fsize(p("amp-watch.db-wal")) // 1024,
        subs=c.execute("SELECT COUNT(*) n FROM subs").fetchone()["n"], open_threads=open_threads,
        undelivered=old["n"], oldest_undelivered_s=int(t - old["m"]) if old["m"] else None, hold=bool(hold_info()), streams=streams, counters=delta, gate=gate, pool=pool_stats())


# ---------------------------------------------------------------- reconcile
def list_fingerprints(acct, cfg=None):
    """Cheap change check (Nov 24): two `amp threads list --json` calls (~1-2 s each, any number of threads) instead of one export per thread.
    -> {tid: "updated|messageCount|archived(0/1)"} or None if either call failed (caller then exports as before).
    Archived = present with --include-archived but absent without it (both lists are newest-first, so this is exact within the limit)."""
    cfg = cfg or load_cfg(); lim = max(1, min(500, int(cfg["idle_list_limit"])))
    def pages(extra):
        rows = []
        for pg in range(max(1, int(cfg["idle_list_pages"]))):
            rc, o, err = amp(acct, ["threads", "list", "--json"] + extra + ["--limit", str(lim), "--offset", str(pg * lim)], timeout=90)
            if rc != 0: log("idle_list_error", level="warn", account=acct, rc=rc, error=scrub(err or o, 160)); return None
            x = json.loads(o)
            if not isinstance(x, list): return None
            rows += x
            if len(x) < lim: break
        return rows
    out = {}
    try:
        A = pages(["--include-archived"])
        if A is None: return None
        B = pages([])
        if B is None: return None
        live = {x.get("id") for x in B if isinstance(x, dict)}
        for x in A:
            if isinstance(x, dict) and x.get("id") and x.get("updated"):
                out[x["id"]] = f"{x['updated']}|{x.get('messageCount')}|{0 if x['id'] in live else 1}"
        return out
    except (ValueError, TypeError) as e:
        log("idle_list_error", account=acct, error=scrub(repr(e), 160)); return None


def idle_skip_reason(tid, fp, cfg, t=None):
    """Decide whether reconcile may skip re-exporting this thread. -> (skip: bool, why: str). Records the fingerprint as a side effect.
    Skip ONLY when: the thread is idle in our DB (finished/errored/waiting, not working), its archived flag is known, the list fingerprint
    equals the one recorded AND we exported after that fingerprint was first seen, nothing is queued/retrying for it, and the last full
    export is younger than idle_full_export_s. Anything else (or no fingerprint) -> export as before."""
    t = now_ts() if t is None else t; c = db()
    r = c.execute("SELECT state, working, archived, last_eval_at, list_fp, list_fp_ts FROM threads WHERE thread_id=?", (tid,)).fetchone()
    if r is None: return False, "no-row"
    if fp is None: return False, "not-in-list"
    if fp != r["list_fp"]:
        c.execute("UPDATE threads SET list_fp=?, list_fp_ts=? WHERE thread_id=?", (fp, t, tid)); return False, "changed"
    if r["state"] not in IDLE_STATES or r["working"]: return False, "not-idle"
    if r["archived"] is None: return False, "archived-unknown"
    if str(int(bool(r["archived"]))) != fp.rsplit("|", 1)[-1]: return False, "archived-flip"
    if (r["last_eval_at"] or 0) <= (r["list_fp_ts"] or 0): return False, "not-exported-since"
    if t - (r["last_eval_at"] or 0) >= cfg["idle_full_export_s"]: return False, "full-refresh-due"
    with _gate_lock: busy = tid in INFLIGHT or tid in PENDING_EVAL
    with _retry_lock: busy = busy or tid in STUCK_RETRY
    if busy: return False, "busy"
    c.execute("UPDATE threads SET last_check_at=? WHERE thread_id=?", (t, tid))
    return True, "unchanged"


def reconcile(src="reconcile"):
    cfg = load_cfg(); n = 0; t0 = time.time(); res = {}; new = 0; per = {}; jobs = []; skipped = 0; why = {}; late = []
    for acct in cfg["accounts"]:
        if not os.path.isdir(os.path.join(AMP_CRED_ROOT, acct)): continue
        check_login(acct)
        subs = subscribed_ids(acct)
        fps = list_fingerprints(acct, cfg) if (subs and cfg.get("idle_skip_enabled", True)) else None
        t_list = now_ts()                         # after the list returned: every export below starts later than this
        for tid in subs:
            if fps is not None:
                skip, w = idle_skip_reason(tid, fps.get(tid), cfg)
                why[w] = why.get(w, 0) + 1
                if skip: skipped += 1; continue
                if w == "no-row" and fps.get(tid): late.append((tid, fps[tid], t_list))   # first sight: record the fingerprint after the export made the row
            jobs.append(evaluate(acct, tid, src)); n += 1; per[acct] = per.get(acct, 0) + 1
    wait_s = max(300, cfg["giant_export_timeout_s"] + 120)
    for j in jobs:                                # pool runs them in parallel (bounded); wait for all so the summary is real
        r = j.wait(wait_s) or "timeout"
        res[r] = res.get(r, 0) + 1; new += 1 if j.new_event else 0
    for tid, fp, ts_ in late:                     # fp seen before the export started, so "exported since" (last_eval_at > list_fp_ts) holds
        db().execute("UPDATE threads SET list_fp=?, list_fp_ts=? WHERE thread_id=? AND list_fp IS NULL", (fp, ts_, tid))
    kv_set("last_reconcile", iso()); kv_set("last_reconcile_ts", now_ts())
    log("reconcile_done", checked=n, skipped_unchanged=skipped, skip_reasons=why, source=src, duration_s=round(time.time() - t0, 1), ok=res.get("ok", 0), errors=res.get("error", 0),
        rate_limited=res.get("rate_limited", 0), coalesced=res.get("coalesced", 0) + res.get("queue_full", 0), new_events=new, per_account=per)
    return n


def reconcile_loop(stop):
    try: reconcile("startup")
    except Exception as e: log("reconcile_error", error=scrub(repr(e), 200))
    last = now_ts()
    while not stop.is_set():
        cfg = load_cfg()
        rem = max(0.0, cfg["reconcile_s"] - (now_ts() - last))
        if rem > 0 and stop.wait(min(30.0, rem)):
            break
        if now_ts() - last < load_cfg()["reconcile_s"]:
            continue
        last = now_ts()
        try: reconcile()
        except Exception as e: log("reconcile_error", error=scrub(repr(e), 200))


# ---------------------------------------------------------------- wake delivery
def resolve_agent(cfg, bot):
    b = slug(bot)
    if re.fullmatch(r"[0-9a-f-]{36}", b): return b
    return cfg["roster"].get(b)


# ---------------------------------------------------------------- HOLD mode (usage-based pause)
def hold_path(): return p("HOLD")
def hold_exempt_path(): return p("HOLD_EXEMPT")
EXEMPT_HEADER = "# HOLD exemptions. One caller name per line. Comments are allowed.\n"


def hold_info():
    """None when not on hold, else {reason, since, since_ts, by}. HOLD is a flag file: the daemon keeps streaming, reconciling and
    recording events, but dispatch_once() sends no wake to non-exempt bots (no webhook, no inbox file); their outbox rows stay
    'pending' (exactly-once intact). Bots listed in HOLD_EXEMPT still get their normal wakes."""
    f = hold_path()
    if not os.path.exists(f): return None
    d = jload(f, {})
    if not isinstance(d, dict): d = {}
    d.setdefault("reason", "(no reason recorded)"); d.setdefault("since", None)
    return d


def hold_exempt_names():
    """Canonical lowercase bot names from HOLD_EXEMPT (file order, unique). Missing or unreadable file = no exemptions.
    Lines may be any case; '# ...' comments and blank lines are ignored."""
    f = hold_exempt_path()
    if not os.path.exists(f): return []
    seen, out = set(), []
    try:
        for raw in open(f):
            line = raw.split("#", 1)[0].strip()
            if not line: continue
            k = slug(line)
            if k in seen: continue
            seen.add(k); out.append(k)
    except OSError:
        return []
    return out


def is_hold_exempt(bot):
    return bool(bot) and slug(bot) in set(hold_exempt_names())


def roster_bot_name(bot):
    """Return the roster key as printed by `amp_watch.py bots`, or None if unknown."""
    if not bot or not str(bot).strip(): return None
    b = slug(bot)
    return b if b in load_cfg()["roster"] else None


def _write_hold_exempt(names):
    """Write canonical names (one per line) with the standard header. Empty list removes the file."""
    path = hold_exempt_path()
    if not names:
        try: os.remove(path)
        except OSError: pass
        return
    os.makedirs(STATE, exist_ok=True)
    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "w") as f:
            fd = None
            f.write(EXEMPT_HEADER)
            for n in names: f.write(n + "\n")
    finally:
        if fd is not None:
            os.close(fd)
    os.replace(tmp, path)


def held_counts():
    """Pending outbox counts for bots that are actually held (HOLD-exempt bots are omitted)."""
    ex = set(hold_exempt_names())
    out = {}
    for r in db().execute("SELECT bot, COUNT(*) n FROM outbox WHERE status='pending' GROUP BY bot ORDER BY bot"):
        if slug(r["bot"]) in ex: continue
        out[r["bot"]] = r["n"]
    return out


def _hold_edge(on):
    """Log hold start/end once per transition even when the HOLD file was created/removed by hand (kv remembers the last state)."""
    prev = kv_get("hold_on", "0") == "1"
    if on and not prev:
        kv_set("hold_on", "1"); h = hold_info() or {}
        log("hold_seen", reason=h.get("reason"), since=h.get("since"), held=held_counts(), note="HOLD file present: wakes are paused, events keep recording")
    elif prev and not on:
        kv_set("hold_on", "0"); kv_set("hold_released_ts", now_ts())
        log("hold_ended", held=held_counts(), note="HOLD removed: held wakes are delivered batched, one per bot")


def build_prompt(bot, rows, wake_id, cfg, held_n=0):
    MAXL = 25
    lines = [f"AMP WATCH: {len(rows)} Amp thread update(s) for you ({bot}). This is an amp_watch.py wake (box daemon), not a Streams choice "
             f"and not a message-watch hit; act on it even though there is no stream_id. Batch {wake_id}, {now_dt():%H:%M}."
             + (f" {held_n} of these were held during a usage pause (HOLD) and are delivered now in this single wake; older ones may already be stale, read before acting." if held_n else "")]
    for i, r in enumerate(rows[:MAXL], 1):
        tag = {"finished": "FINISHED", "errored": "ERRORED", "waiting": "WAITING ON INPUT", "stuck": "STUCK", "stalled": "STALLED - MUST ACT",
               "already": "ALREADY DONE BEFORE YOU SUBSCRIBED - READ AND ACT NOW", "selfreg": "SELF-REGISTERED - FYI ONLY"}.get(r["kind"], r["kind"].upper())
        lines.append(f"{i}. [{tag}] {trim(r['title'], 80)} ({r['account']} account) - {r['line']}\n   {'https://ampcode.com/threads/' + r['thread_id']}"
                     + (f"\n   Last assistant message: \"{trim(r['last_text'], cfg['msg_max'])}\"" if r["last_text"] else ""))
    if len(rows) > MAXL: lines.append(f"... and {len(rows) - MAXL} more update(s); the full list is in your inbox (amp_watch.py inbox --by '{bot}') and this wake's items.")
    if any(r["kind"] == "already" for r in rows):
        lines.append("ALREADY DONE items: the thread finished (or errored / is waiting) BEFORE you subscribed, so no other wake comes for that turn. "
                     "Read it now and act in this turn; they are MUST-ACT exactly like STALLED items (same four ways to clear them, below).")
    if any(r["kind"] == "selfreg" for r in rows):
        lines.append("SELF-REGISTERED items are FYI ONLY. A configured caller registered an Amp thread with a reason. "
                     f"Relay one plain line per item to {owner_label(cfg)}: caller, thread title or link, and reason. "
                     f"Do not approve, continue, or remove anything unless {owner_label(cfg)} asks. "
                     f"Full log: amp_watch.py selfreg --since 24h ({p('self-registrations.jsonl')}).")
    if all(r["kind"] == "selfreg" for r in rows):
        lines.append(f"The same text is in your inbox: amp_watch.py inbox --by '{bot}' (add --ack once relayed).")
        return "\n".join(lines)
    if any(r["kind"] in ("stalled", "already") for r in rows):
        lines.append("STALLED items are MUST-ACT: a thread you follow is idle and its goal is not done. An inbox acknowledgement does not clear them. "
                     "For EACH one do exactly one of: (a) continue it (amp_watch.py continue ..., rules enforced; this resolves it); "
                     "(b) archive it once the goal is done, then: amp_watch.py resolve --thread <T-id> --by '" + bot + "' --as archived; "
                     f"(c) raise the named blocker to {owner_label(cfg)}, then: amp_watch.py resolve --thread <T-id> --by '" + bot + "' --as blocker --text '<the blocker>'; "
                     "(d) goal reached / no longer needed: amp_watch.py done --thread <T-id> --by '" + bot + "' --reason '<why>'. "
                     f"Unresolved items come back every {cfg.get('stall_renotify_min', 120)} min. Overview: amp_watch.py stalled --by '{bot}'.")
    lines.append(f"Read a thread in full: python3 {ROOT}/scripts/amp_watch.py read --thread <T-id>. Continue it (rules enforced): "
                 f"amp_watch.py continue --by '{bot}' --thread <T-id> --prompt-file F --queue (or --steer for a correction to work in progress). Stop following: amp_watch.py unsubscribe --thread <T-id> --by '{bot}'. "
                 f"Do not paste whole threads to {owner_label(cfg)}; summarize. "
                 f"The same text is in your inbox: amp_watch.py inbox --by '{bot}' (add --ack once handled).")
    return "\n".join(lines)


def inbox_write(bot, payload):
    os.makedirs(p("inbox"), exist_ok=True)
    fn = p("inbox", slug(bot) + ".jsonl"); wid = payload.get("wake_id") or payload.get("event_key")
    try:
        if wid and any(json.loads(l).get("event_key") == wid or json.loads(l).get("wake_id") == wid for l in open(fn)): return   # retry: already recorded
    except OSError: pass
    with open(fn, "a") as f:
        f.write(json.dumps({"at": iso(), **payload}, ensure_ascii=False) + "\n")


def transport_send(cfg, bot, payload):
    """Write an inbox copy, then post the configured webhook when one exists."""
    import msg_watch as mw
    inbox_write(bot, payload)
    agent = resolve_agent(cfg, bot)
    url = key = None
    if agent:
        url, key, info = mw.resolve_webhook(agent)
    if url:
        code, body = mw.http_post(url, key, payload)
        ok = bool(code and 200 <= code < 300)
        if ok: return True, True, "webhook", f"http {code}"
        return False, (not mw.retryable(code, body)), "webhook", scrub(f"http {code} {(body or '')[:100]}".replace("\n", " "), 160)
    if not handoff_bot(cfg) or slug(bot) == slug(handoff_bot(cfg)):
        return True, True, "inbox-file", f"no webhook for {bot}; written to inbox file"
    return False, True, "unwakeable", f"no webhook for {bot}; written to inbox file"


def hand_to_handoff(cfg, bot, rows, why, wake_id):
    target = handoff_bot(cfg)
    if not target:
        return False
    payload = {"type": "amp_watch.handoff", "source": "amp_watch.py", "event_key": wake_id, "for_bot": bot, "why": why,
               "items": [{"thread": r["thread_id"], "kind": r["kind"], "title": r["title"], "line": r["line"]} for r in rows]}
    payload["prompt"] = payload["summary"] = (f"AMP WATCH HANDOFF to {target}: could not wake {bot} ({why}). Their Amp thread updates:\n" +
        "\n".join(f"- [{r['kind']}] {trim(r['title'], 70)} https://ampcode.com/threads/{r['thread_id']} - {r['line']}" for r in rows) +
        f"\nRelay or act per the owner's note. Wake id {wake_id}.")
    ok, final, tr, detail = transport_send(cfg, target, payload)
    log("handoff", for_bot=bot, target=target, wake=wake_id, ok=ok, transport=tr, why=why, threads=[r["thread_id"] for r in rows])
    return ok


def dispatch_once():
    hold = hold_info(); _hold_edge(bool(hold))
    if hold and not hold_exempt_names(): return 0   # HOLD, no exemptions: nothing leaves the box; outbox stays pending
    cfg = load_cfg(); c = db(); t = now_ts()
    bots = [r["bot"] for r in c.execute("SELECT DISTINCT bot FROM outbox WHERE status='pending' AND not_before<=?", (t,))]
    sent = 0
    rel = float(kv_get("hold_released_ts", 0) or 0)
    for bot in bots:
        if os.path.exists(hold_path()) and not is_hold_exempt(bot):
            continue                                # HOLD: skip non-exempt bots (exempt bots still get normal wakes)
        bs = c.execute("SELECT * FROM bot_state WHERE bot=?", (bot,)).fetchone()
        if not bs:
            c.execute("INSERT OR IGNORE INTO bot_state(bot) VALUES(?)", (bot,)); bs = c.execute("SELECT * FROM bot_state WHERE bot=?", (bot,)).fetchone()
        if bs["next_try"] > t: continue
        rows = c.execute("SELECT o.id oid, o.thread_id, o.created_ts, e.kind, e.title, e.line, e.last_text, e.account, e.created_ts ets, e.activity_ts FROM outbox o JOIN events e ON e.id=o.event_id "
                         "WHERE o.bot=? AND o.status='pending' AND o.not_before<=? ORDER BY o.created_ts", (bot, t)).fetchall()
        if not rows: continue
        if t - min(r["created_ts"] for r in rows) < cfg["batch_window_s"]: continue   # collect the batch
        if t - (bs["last_wake_ts"] or 0) < cfg["min_wake_gap_s"]: continue            # bot just woke: merge into next wake
        wake_id = f"w-{now_dt():%m%d-%H%M%S}-{uuid.uuid4().hex[:4]}"
        ids = [r["oid"] for r in rows]; qm = ",".join("?" * len(ids))
        c.execute(f"UPDATE outbox SET status='sending', wake_id=? WHERE id IN ({qm}) AND status='pending'", [wake_id] + ids)
        c.execute("INSERT INTO wakes(wake_id,bot,status,attempt,created_at) VALUES(?,?,'sending',?,?)", (wake_id, bot, bs["fails"] + 1, iso()))
        # held_n annotates the post-release batch only; exempt bots waking during HOLD get a normal wake
        held_n = sum(1 for r in rows if r["created_ts"] < rel) if rel and t - rel < 3600 and not os.path.exists(hold_path()) else 0
        prompt = build_prompt(bot, rows, wake_id, cfg, held_n=held_n)
        payload = {"type": "amp_watch.batch", "source": "amp_watch.py", "event_key": wake_id, "wake_id": wake_id, "bot": bot,
                   "count": len(rows), "items": [{"thread": r["thread_id"], "kind": r["kind"], "title": r["title"], "account": r["account"],
                                                  "line": r["line"], "last_assistant_message": r["last_text"], "must_act": r["kind"] in ("stalled", "already"), "fyi": r["kind"] == "selfreg"} for r in rows],
                   "at": iso(), "prompt": prompt, "summary": prompt}
        if held_n: payload["held_count"] = held_n
        ok, final, tr, detail = transport_send(cfg, bot, payload)
        if ok:
            c.execute("UPDATE wakes SET status='ok', transport=?, detail=? WHERE wake_id=?", (tr, detail, wake_id))   # first, so a crash can't re-send
            c.execute(f"UPDATE outbox SET status='delivered', delivered_ts=? WHERE id IN ({qm})", [now_ts()] + ids)
            c.execute("UPDATE bot_state SET fails=0, next_try=0, last_wake_ts=? WHERE bot=?", (now_ts(), bot))
            for r in rows:
                c.execute("DELETE FROM subs WHERE once=1 AND thread_id=? AND bot=?", (r["thread_id"], bot))
            td = now_ts(); lat = []
            for r in rows:
                ets = r["ets"] or r["created_ts"]; act = r["activity_ts"]
                if act and act > ets: act = ets
                lat.append({"thread": r["thread_id"], "kind": r["kind"], "latency_s": round(td - (act or ets), 1), "queue_s": round(td - ets, 1),
                            "detect_s": round(ets - act, 1) if act else None})
            hm = re.match(r"http (\d+)", detail or "")
            stat("wakes_ok")
            log("wake", bot=bot, wake=wake_id, transport=tr, count=len(rows), batch=len(rows), threads=[r["thread_id"] for r in rows], detail=detail,
                http=int(hm.group(1)) if hm else None, attempt=bs["fails"] + 1, retries=bs["fails"], items=lat,
                latency_max_s=max(x["latency_s"] for x in lat), hold_s=round(td - min(r["created_ts"] for r in rows), 1))
            sent += 1
            continue
        fails = bs["fails"] + 1
        c.execute("UPDATE wakes SET status='failed', transport=?, detail=? WHERE wake_id=?", (tr, detail, wake_id))
        hm = re.match(r"http (\d+)", detail or "")
        stat("wakes_failed")
        log("wake_failed", bot=bot, wake=wake_id, transport=tr, attempt=fails, retries=fails - 1, detail=detail, http=int(hm.group(1)) if hm else None,
            final=bool(final or fails >= cfg["wake_fail_limit"]), count=len(rows), threads=[r["thread_id"] for r in rows])
        if final or fails >= cfg["wake_fail_limit"]:
            hand_to_handoff(cfg, bot, rows, detail if final else f"{fails} failed wakes: {detail}", wake_id)
            c.execute(f"UPDATE outbox SET status='handed' WHERE id IN ({qm})", ids)
            c.execute("UPDATE bot_state SET fails=0, next_try=0 WHERE bot=?", (bot,))
        else:
            c.execute(f"UPDATE outbox SET status='pending', wake_id=NULL WHERE id IN ({qm})", ids)
            bo = cfg["wake_backoff_s"]
            c.execute("UPDATE bot_state SET fails=?, next_try=? WHERE bot=?", (fails, now_ts() + bo[min(fails - 1, len(bo) - 1)], bot))
    return sent


def recover_sending():
    """Startup: rows left 'sending' by a crash. If the wake row says ok, they were delivered; else re-queue."""
    c = db()
    for r in c.execute("SELECT DISTINCT wake_id FROM outbox WHERE status='sending'").fetchall():
        w = c.execute("SELECT status FROM wakes WHERE wake_id=?", (r["wake_id"],)).fetchone()
        if w and w["status"] == "ok":
            c.execute("UPDATE outbox SET status='delivered', delivered_ts=? WHERE wake_id=? AND status='sending'", (now_ts(), r["wake_id"]))
            log("recover_marked_delivered", wake=r["wake_id"])
        else:
            c.execute("UPDATE outbox SET status='pending', wake_id=NULL WHERE wake_id=? AND status='sending'", (r["wake_id"],))
            log("recover_requeued", wake=r["wake_id"], note="crash during send; wake_id in payload lets the receiver dedupe if it did arrive")


TICK_S = 5

def tick_loop(stop):
    cfg = load_cfg(); last_stuck = 0; last_side = 0; last_ck = now_ts(); last_prune = now_ts(); last_stall = now_ts() - cfg["stall_check_s"] + 90   # first stall scan ~90 s after start (after startup reconcile)
    last_health = now_ts() - cfg["health_s"] + 30      # first snapshot ~30 s after start
    while not stop.wait(TICK_S):
        try:
            cfg = load_cfg()
            touch_heartbeat()
            dispatch_once()
            process_pending()
            with _retry_lock: due = [tid for tid, (ts, n) in STUCK_RETRY.items() if ts <= now_ts()]
            for tid in due:
                if gate_wait(tid) > 0 or tid in INFLIGHT: continue      # gate closed / export running: process_pending / next tick handles it, no extra export
                acct = subscribed_ids().get(tid)
                if acct: evaluate(acct, tid, "stream-retry", stream_says_done=True)
                else:
                    with _retry_lock: STUCK_RETRY.pop(tid, None)
            if now_ts() - last_stuck > 60:
                last_stuck = now_ts(); cutoff = now_ts() - cfg["stuck_min"] * 60
                for r in db().execute("SELECT t.thread_id, t.account, t.last_activity, t.last_eval_at FROM threads t WHERE t.state='working' "
                                      "AND t.thread_id IN (SELECT thread_id FROM subs)").fetchall():
                    act = parse_iso_ts(r["last_activity"] or "")
                    if act and act < cutoff and now_ts() - (r["last_eval_at"] or 0) > 300 and r["thread_id"] not in INFLIGHT:
                        evaluate(r["account"], r["thread_id"], "stuck-sweep")
            if now_ts() - last_side > 60: last_side = now_ts(); ingest_side_logs()
            if cfg.get("stall_enabled", True) and now_ts() - last_stall > cfg["stall_check_s"]:
                last_stall = now_ts(); stall_scan()
            if now_ts() - last_ck > cfg["checkpoint_s"]: last_ck = now_ts(); wal_checkpoint()
            if now_ts() - last_health > cfg["health_s"]: last_health = now_ts(); health_snapshot()
            if now_ts() - last_prune > 86400: last_prune = now_ts(); prune_logs()
        except Exception as e:
            log("tick_error", error=scrub(repr(e), 200), tb=scrub(traceback.format_exc()[-600:], 600))


def guarded(fn, name, stop):
    """Run a daemon thread body; if it raises, log and restart it after 10 s (a dead stream/tick thread must not go unnoticed)."""
    def run(*args):
        while not stop.is_set():
            try: fn(*args); return
            except Exception as e:
                log("thread_crash", thread=name, error=scrub(repr(e), 200), tb=scrub(traceback.format_exc()[-800:], 800))
                stop.wait(10)
    return run


def startup_login_check(cfg, join_s=45):
    """Fast detection after a snapshot restore: probe every account's login in parallel at daemon start (before streams are spawned).
    A dead login raises ALERT-login-expired.<acct>, starts the device login once and wakes handoff_bot."""
    accts = list(cfg["accounts"])
    def one(acct):
        try:
            if not os.path.isdir(os.path.join(AMP_CRED_ROOT, acct)) and not has_api_key(acct):
                mark_login(acct, False, f"no saved login directory for {acct}"); log("startup_login_check", account=acct, ok=False, note="no cred dir"); return
            ok = check_login(acct); log("startup_login_check", account=acct, ok=ok, auth=auth_mode(acct))
        except Exception as e: log("login_alert_error", account=acct, error=scrub(repr(e), 200))
    ts = [threading.Thread(target=one, args=(a,), daemon=True, name=f"login-probe-{a}") for a in accts]
    for t in ts: t.start()
    end = time.time() + join_s
    for t in ts: t.join(max(0.1, end - time.time()))


def run_daemon(a=None):
    os.makedirs(STATE, exist_ok=True)
    lk = open(p("daemon.lock"), "w")
    try: fcntl.flock(lk, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError: print("amp_watch daemon already running"); return 0
    open(p("daemon.pid"), "w").write(str(os.getpid()))
    stop = threading.Event(); got = {}
    def on_sig(n, _f): got["sig"] = signal.Signals(n).name; stop.set()
    for sg in (signal.SIGTERM, signal.SIGINT): signal.signal(sg, on_sig)
    threading.excepthook = lambda args: log("thread_crash", thread=getattr(args.thread, "name", "?"), error=scrub(repr(args.exc_value), 200))
    cfg = load_cfg()
    hb_age = None
    try: hb_age = int(now_ts() - int(open(p("heartbeat")).read()))
    except Exception: pass
    prev_clean = kv_get("clean_stop")
    if prev_clean == "0": log("daemon_unclean_prev_exit", note="previous daemon did not shut down cleanly (crash, kill or watchdog)", heartbeat_age_s=hb_age)
    kv_set("clean_stop", "0")
    log("daemon_start", pid=os.getpid(), accounts=cfg["accounts"], prev_clean=(None if prev_clean is None else prev_clean == "1"), log_dir=LOGS_DIR())
    prune_logs(); wal_checkpoint("startup")
    recover_sending()
    ths = [threading.Thread(target=guarded(tick_loop, "tick", stop), args=(stop,), daemon=True, name="tick"),
           threading.Thread(target=guarded(reconcile_loop, "reconcile", stop), args=(stop,), daemon=True, name="reconcile")]
    startup_login_check(cfg)
    for acct in cfg["accounts"]:
        if account_ready(acct) or login_flagged(acct):
            ths.append(threading.Thread(target=guarded(stream_loop, f"stream-{acct}", stop), args=(acct, stop), daemon=True, name=f"stream-{acct}"))
    for t in ths: t.start()
    start_export_pool(stop)
    while not stop.wait(2): pass
    log("daemon_stop", pid=os.getpid(), signal=got.get("sig"), uptime_s=int(time.time() - T_START))
    try: health_snapshot("shutdown"); wal_checkpoint("shutdown"); kv_set("clean_stop", "1")
    except Exception as e: log("tick_error", error=scrub(repr(e), 200))
    return 0


def cmd_once(a):
    recover_sending(); n = reconcile("once"); s = 0
    deadline = now_ts() + (a.wait if hasattr(a, "wait") and a.wait else 0)
    s += dispatch_once()
    print(f"reconciled {n} thread(s), sent {s} wake(s)")


# ---------------------------------------------------------------- stall detection (Nov 23): followed threads idle with the goal not done
# A subscription is OPEN until the thread is archived (seen in an export), the bot runs `done --reason`, or it unsubscribes.
# An OPEN thread that is not running (finished / errored / waiting) and has not changed for stall_min minutes is STALLED: one
# MUST-ACT item for that bot, through the normal outbox (so batching, HOLD, webhooks, inbox and hand-off all apply).
# Inbox --ack does not clear it; only `resolve` / `done` / `continue` / unsubscribe, or the thread itself moving or being archived.
# The watcher NEVER starts or continues a thread here: this code reads the local DB and writes events/outbox rows only (no Amp calls).
RESOLUTIONS = {"continued": "bot says it continued the thread (re-raised if the thread has not moved after stall_verify_min)",
               "archived": "bot says it archived the thread (re-raised if no export shows it archived after stall_verify_min)",
               "blocker": "caller raised the named blocker to the configured owner (--text = the blocker; reminder after stall_blocker_recheck_h)",
               "done": "goal reached / no longer needed (--text = reason); closes the follow"}
STALL_OPEN = ("STALLED", "STALLED (due now)", "REOPEN (claim not seen)")
IDLE_STATES = ("finished", "errored", "waiting")


def _age_min(iso_s):
    a = parse_iso_ts(iso_s or "")
    return None if a is None else max(0.0, (now_ts() - a) / 60)


def _fmt_age(m):
    if m is None: return "?"
    if m < 90: return f"{int(m)}m"
    if m < 48 * 60: return f"{m / 60:.1f}h"
    return f"{m / 1440:.1f}d"


def _episode(t):
    return f"{t['state']}|{t['last_msg_id'] or ''}"


def followed_view(by=None, cfg=None):
    """Read-only view of every non-once subscription: open?, idle?, age, stall status. No writes, no Amp calls.
    stall: '' (not idle / closed), 'idle' (under threshold), 'STALLED (due now)' (would notify on the next scan),
    'STALLED' (notified, unresolved), 'REOPEN (claim not seen)', 'resolved:<how>'."""
    cfg = cfg or load_cfg(); c = db(); t = now_ts(); out = []
    q = ("SELECT s.thread_id, s.bot, s.account, s.goal, s.stall_min, s.closed_at, s.closed_reason, s.note, s.once, t.title, t.state, t.working, "
         "t.last_activity, t.last_msg_id, t.last_text, t.archived, t.last_eval_at, t.last_check_at FROM subs s LEFT JOIN threads t ON t.thread_id=s.thread_id WHERE s.once=0")
    for r in c.execute(q + (" AND s.bot_slug=?" if by else "") + " ORDER BY s.bot, t.last_activity", (slug(by),) if by else ()).fetchall():
        x = dict(r); lim = r["stall_min"] or cfg["stall_min"]
        x["open"] = not r["closed_at"] and not r["archived"]
        x["running"] = bool(r["working"]) or r["state"] == "working"
        x["idle"] = bool(x["open"] and not x["running"] and r["state"] in IDLE_STATES)
        x["age_min"] = _age_min(r["last_activity"]); x["stall_min_eff"] = lim; x["stall"] = ""
        x["login_expired"] = login_flagged(r["account"] or "")
        if x["idle"]:
            ep = _episode(r)
            srow = c.execute("SELECT * FROM stalls WHERE thread_id=? AND bot=? AND episode=?", (r["thread_id"], r["bot"], ep)).fetchone()
            x["stall_row"] = dict(srow) if srow else None
            over = x["age_min"] is not None and x["age_min"] >= lim
            if not srow: x["stall"] = "STALLED (due now)" if over else "idle"
            elif srow["resolved_ts"] is None: x["stall"] = "STALLED (due now)" if (t - (srow["last_notify_ts"] or 0) >= cfg["stall_renotify_min"] * 60) else "STALLED"
            elif srow["recheck_ts"] and t >= srow["recheck_ts"]: x["stall"] = "REOPEN (claim not seen)"
            else: x["stall"] = "resolved:" + (srow["resolution"] or "?")
        out.append(x)
    return out


def _view_line(x):
    sr = x.get("stall_row") or {}
    extra = ""
    if x["stall"].startswith("resolved") and sr.get("resolution_text"): extra = f" ({trim(sr['resolution_text'], 60)})"
    if sr.get("notify_count"): extra += f" [notified {sr['notify_count']}x]"
    return (f"{x['bot']:<22} {x['thread_id']} {('working' if x['running'] else (x['state'] or '?')):<8} idle {_fmt_age(x['age_min']):>6} "
            f"(stall at {x['stall_min_eff']}m) {x['stall'] or '-':<24} {trim(x['title'] or '', 48)}"
            + (f" goal={trim(x['goal'], 30)!r}" if x["goal"] else "") + extra + (" [login expired: data may be stale]" if x["login_expired"] else "")
            + (" [archived? not re-exported yet]" if x["archived"] is None else ""))


def _emit_stall(c, x, srow, note, cfg):
    """One STALLED event + one outbox row for this bot only. -> event id."""
    n = (srow["notify_count"] if srow else 0) + 1
    ep = _episode(x)
    key = f"{x['thread_id']}|stalled|{x['bot']}|{ep}|{n}"
    st = x["state"]
    line = (f"STALLED: open followed thread idle {_fmt_age(x['age_min'])} (threshold {x['stall_min_eff']} min), last state {st}"
            + (f", goal: {x['goal']}" if x["goal"] else ", no goal set (open until archived or done)")
            + (f"; {note}" if note else "") + (f"; reminder #{n}" if n > 1 else ""))
    cur = c.execute("INSERT OR IGNORE INTO events(key,thread_id,account,kind,title,line,last_text,source,created_at,created_ts,activity_ts) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (key, x["thread_id"], x["account"], "stalled", x["title"] or x["thread_id"], line, trim(x["last_text"] or "", cfg["msg_max"]), "stall-scan",
                     iso(), now_ts(), parse_iso_ts(x["last_activity"] or "")))
    if cur.rowcount == 0: return None
    eid = cur.lastrowid
    c.execute("INSERT OR IGNORE INTO outbox(event_id,bot,thread_id,status,created_ts,not_before) VALUES(?,?,?,'pending',?,?)", (eid, x["bot"], x["thread_id"], now_ts(), now_ts()))
    return eid, n


def subscribe_wake(tid, bot, cfg=None):
    """Nov 24 (Security missed a turn that ended 2 s before it subscribed): a new follow on a thread that is ALREADY idle
    (finished / errored / waiting) and younger than its stall threshold gets ONE immediate must-act item through the normal outbox
    (batching, HOLD / usage guard, webhook, inbox, handoff all apply). Dedupe: the item is recorded as this episode's first
    stall notification, so the stall scan does not fire again at the threshold (it re-notifies after stall_renotify_min if unresolved);
    skipped if this bot already has a stall row or a normal wake for this exact episode. Idle >= threshold: left to the stall scan
    (fires within stall_check_s). DB only, no Amp calls, never starts or continues a thread. -> 'queued' or 'skip:<why>'."""
    cfg = cfg or load_cfg(); c = db(); t = now_ts()
    if not cfg.get("subscribe_wake_enabled", True): return "skip:disabled"
    r = c.execute("SELECT s.once, s.stall_min, s.goal, s.closed_at, t.title, t.account, t.state, t.working, t.archived, t.last_activity, t.last_msg_id, t.last_text "
                  "FROM subs s JOIN threads t ON t.thread_id=s.thread_id WHERE s.thread_id=? AND s.bot=?", (tid, bot)).fetchone()
    if not r: return "skip:no-sub"
    if r["once"]: return "skip:once"
    if r["closed_at"] or r["archived"]: return "skip:closed"
    if r["working"] or r["state"] not in IDLE_STATES: return "skip:not-idle"
    lim = r["stall_min"] or cfg["stall_min"]; age = _age_min(r["last_activity"])
    if age is not None and age >= lim: return "skip:stall-scan-covers"
    ep = f"{r['state']}|{r['last_msg_id'] or ''}"
    c.execute("BEGIN IMMEDIATE")
    try:
        if c.execute("SELECT 1 FROM stalls WHERE thread_id=? AND bot=? AND episode=?", (tid, bot, ep)).fetchone():
            c.execute("COMMIT"); return "skip:already-notified"
        if c.execute("SELECT 1 FROM outbox o JOIN events e ON e.id=o.event_id WHERE o.thread_id=? AND o.bot=? AND e.key=? AND o.status IN ('pending','sending','delivered')",
                     (tid, bot, f"{tid}|{r['state']}|{r['last_msg_id']}")).fetchone():
            c.execute("COMMIT"); return "skip:already-woken"
        line = (f"{r['state'].upper()} {_fmt_age(age)} ago, BEFORE you subscribed: no other wake comes for this turn. Read it now and act"
                + (f"; goal: {r['goal']}" if r["goal"] else "") + f" (stall threshold {lim} min)")
        cur = c.execute("INSERT OR IGNORE INTO events(key,thread_id,account,kind,title,line,last_text,source,created_at,created_ts,activity_ts) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                        (f"{tid}|already|{bot}|{ep}", tid, r["account"], "already", r["title"] or tid, line, trim(r["last_text"] or "", cfg["msg_max"]),
                         "subscribe", iso(), t, parse_iso_ts(r["last_activity"] or "")))
        if cur.rowcount == 0:
            c.execute("COMMIT"); return "skip:already-notified"
        eid = cur.lastrowid
        c.execute("INSERT OR IGNORE INTO outbox(event_id,bot,thread_id,status,created_ts,not_before) VALUES(?,?,?,'pending',?,?)", (eid, bot, tid, t, t))
        c.execute("INSERT INTO stalls(thread_id,bot,episode,first_ts,last_notify_ts,notify_count,last_event_id) VALUES(?,?,?,?,?,1,?)", (tid, bot, ep, t, t, eid))
        c.execute("COMMIT")
    except Exception:
        c.execute("ROLLBACK"); raise
    log("subscribe_wake", thread=tid, bot=bot, state=r["state"], age_min=round(age or 0, 1), stall_min=lim)
    return "queued"


def stall_scan(dry_run=False):
    """Daemon tick (every stall_check_s): raise / re-raise / auto-clear STALLED items. DB only. -> list of (bot, thread, action)."""
    cfg = load_cfg(); c = db(); t = now_ts(); acts = []
    stale_s = max(3 * cfg["reconcile_s"], 2700)
    for x in followed_view(cfg=cfg):
        tid, bot = x["thread_id"], x["bot"]
        # auto-clear: the thread moved (new message / running), was archived, or the follow was closed
        if not x["idle"]:
            why = "follow-closed" if x["closed_at"] else ("archived-observed" if x["archived"] else ("thread-running" if x["running"] else None))
            if why and not dry_run:
                n = c.execute("UPDATE stalls SET resolved_ts=?, resolution=?, recheck_ts=NULL WHERE thread_id=? AND bot=? AND (resolved_ts IS NULL OR recheck_ts IS NOT NULL)",
                              (t, why, tid, bot)).rowcount
                if n: log("stall_cleared", thread=tid, bot=bot, why=why); acts.append((bot, tid, "cleared:" + why))
            continue
        ep = _episode(x)
        if not dry_run:
            n = c.execute("UPDATE stalls SET resolved_ts=?, resolution='thread-updated', recheck_ts=NULL WHERE thread_id=? AND bot=? AND episode<>? "
                          "AND (resolved_ts IS NULL OR recheck_ts IS NOT NULL)", (t, tid, bot, ep)).rowcount
            if n: log("stall_cleared", thread=tid, bot=bot, why="thread-updated"); acts.append((bot, tid, "cleared:thread-updated"))
        if x["stall"] not in ("STALLED (due now)", "REOPEN (claim not seen)"): continue
        sb = cfg.get("stall_bots", "*")
        if sb != "*" and slug(bot) not in {slug(b) for b in (sb or [])}:
            acts.append((bot, tid, "skip:bot-not-enabled")); continue
        fresh_at = max(x["last_eval_at"] or 0, x.get("last_check_at") or 0)   # Nov 24: an unchanged `threads list` fingerprint also counts
        if x["login_expired"] or (t - fresh_at > stale_s):    # cannot trust a stale state: do not cry wolf
            acts.append((bot, tid, "skip:stale-data")); continue
        if x["archived"] is None:      # no export since the Nov 23 migration has told us archived yes/no: wait for the next reconcile
            acts.append((bot, tid, "skip:archive-unknown")); continue
        srow = x.get("stall_row")
        if srow and srow.get("last_event_id"):
            pend = c.execute("SELECT 1 FROM outbox WHERE event_id=? AND status IN ('pending','sending')", (srow["last_event_id"],)).fetchone()
            if pend: acts.append((bot, tid, "skip:previous-undelivered")); continue   # HOLD / backoff: never pile up reminders
        note = ""
        if x["stall"] == "REOPEN (claim not seen)":
            note = (f"you resolved it as '{srow['resolution']}' {_fmt_age((t - srow['resolved_ts']) / 60)} ago"
                    + (f" ({trim(srow['resolution_text'], 80)})" if srow.get("resolution_text") else "") + " but the thread has not moved")
        acts.append((bot, tid, "notify" if not srow else ("reopen" if note else "renotify")))
        if dry_run: continue
        c.execute("BEGIN IMMEDIATE")
        try:
            r = _emit_stall(c, x, srow, note, cfg)
            if r:
                eid, n = r
                if srow:
                    c.execute("UPDATE stalls SET last_notify_ts=?, notify_count=?, last_event_id=?, resolved_ts=NULL, recheck_ts=NULL WHERE id=?", (t, n, eid, srow["id"]))
                else:
                    c.execute("INSERT INTO stalls(thread_id,bot,episode,first_ts,last_notify_ts,notify_count,last_event_id) VALUES(?,?,?,?,?,?,?)", (tid, bot, ep, t, t, n, eid))
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK"); raise
        if r: log("stall_notify", level="warn", thread=tid, bot=bot, n=r[1], age_min=round(x["age_min"] or 0, 1), state=x["state"], goal=x["goal"], reopen=bool(note))
    return acts


def stall_resolve(tid, bot, how, text=None):
    """Record a resolution for the thread's CURRENT episode (works before a stall too: pre-empts it). -> number of rows touched."""
    cfg = load_cfg(); c = db(); t = now_ts()
    sbot = c.execute("SELECT bot FROM subs WHERE thread_id=? AND bot_slug=? ORDER BY id LIMIT 1", (tid, slug(bot))).fetchone()
    if sbot: bot = sbot["bot"]
    trow = c.execute("SELECT state, last_msg_id FROM threads WHERE thread_id=?", (tid,)).fetchone()
    recheck = None
    if how in ("continued", "archived"): recheck = t + cfg["stall_verify_min"] * 60
    elif how == "blocker": recheck = t + cfg["stall_blocker_recheck_h"] * 3600
    n = c.execute("UPDATE stalls SET resolved_ts=?, resolution=?, resolution_text=?, recheck_ts=? WHERE thread_id=? AND bot=? AND resolved_ts IS NULL",
                  (t, how, text, recheck, tid, bot)).rowcount
    if trow and trow["state"] in IDLE_STATES:
        ep = _episode(trow)
        n += c.execute("INSERT INTO stalls(thread_id,bot,episode,first_ts,last_notify_ts,notify_count,resolved_ts,resolution,resolution_text,recheck_ts) "
                       "VALUES(?,?,?,?,?,0,?,?,?,?) ON CONFLICT(thread_id,bot,episode) DO UPDATE SET resolved_ts=excluded.resolved_ts, "
                       "resolution=excluded.resolution, resolution_text=excluded.resolution_text, recheck_ts=excluded.recheck_ts",
                       (tid, bot, ep, t, t, t, how, text, recheck)).rowcount
    # resolving cancels a still-undelivered STALLED item for this thread+bot (nothing left to tell)
    c.execute("UPDATE outbox SET status='cancelled' WHERE thread_id=? AND bot=? AND status='pending' AND event_id IN (SELECT id FROM events WHERE kind IN ('stalled','already'))", (tid, bot))
    if how == "done":
        c.execute("UPDATE subs SET closed_at=?, closed_reason=? WHERE thread_id=? AND bot=?", (iso(), text, tid, bot))
    log("stall_resolve", thread=tid, bot=bot, resolution=how, text=trim(text or "", 200), rows=n)
    return n


def cmd_resolve(a):
    tid = parse_tid(a.thread); how = a.as_
    if how in ("blocker", "done") and not (a.text or "").strip():
        sys.exit(f"resolve --as {how} needs --text ({'the blocker you raised to the owner' if how == 'blocker' else 'why the goal is done'})")
    srow = db().execute("SELECT bot FROM subs WHERE thread_id=? AND bot_slug=?", (tid, slug(a.by))).fetchone()
    if not srow:
        sys.exit(f"{a.by} is not subscribed to {tid}")
    stall_resolve(tid, srow["bot"], how, (a.text or "").strip() or None)
    print(f"resolved {tid} for {a.by} as {how}: {RESOLUTIONS[how]}" + ("; follow closed" if how == "done" else ""))


def cmd_done(a):
    cmd_resolve(argparse.Namespace(thread=a.thread, by=a.by, as_="done", text=a.reason))


def cmd_idle(a):
    rows = [x for x in followed_view(a.by) if x["idle"]]
    if a.json:
        print(json.dumps([{k: v for k, v in x.items() if k not in ("last_text",)} for x in rows], indent=1, ensure_ascii=False, default=str)); return
    if not rows: print("no idle followed threads" + (f" for {a.by}" if a.by else "")); return
    print(f"{len(rows)} idle followed thread(s) (open = not archived / not done; not running):")
    for x in rows: print("  " + _view_line(x))


def cmd_stalled(a):
    rows = [x for x in followed_view(a.by) if x["idle"] and (x["stall"] in STALL_OPEN)]
    acts = {(b, t): act for b, t, act in stall_scan(dry_run=True)}
    if a.json:
        print(json.dumps([{**{k: v for k, v in x.items() if k not in ("stall_row",)}, "would": acts.get((x["bot"], x["thread_id"]))} for x in rows],
                         indent=1, ensure_ascii=False, default=str)); return
    print(f"STALLED (read-only; nothing sent): {len(rows)}" + (f" for {a.by}" if a.by else ""))
    for x in rows:
        print("  " + _view_line(x) + (f"  -> next scan: {acts[(x['bot'], x['thread_id'])]}" if (x["bot"], x["thread_id"]) in acts else ""))
        if x.get("last_text"): print(f"      last: \"{trim(x['last_text'], 160)}\"")


# ---------------------------------------------------------------- start / continue / read
def read_prompt(a):
    if a.prompt_file: return open(a.prompt_file).read()
    if a.prompt: return a.prompt
    sys.exit("need --prompt or --prompt-file")


def refuse(by, action, acct, reason, **kw):
    log("refused", by=by, action=action, account=acct, reason=reason[:200], **kw)
    print(f"REFUSED: {reason}", file=sys.stderr); sys.exit(3)


# ---------------------------------------------------------------- generic self-registration
# A configured caller may register an unlisted thread with --reason. The id goes into allowlist.json with a note,
# one line goes to the append-only state/amp-watch/self-registrations.jsonl, and one FYI item is queued to handoff_bot.
def selfreg_log_path(): return p("self-registrations.jsonl")


def self_register(tid, by, acct, action, reason, title=None):
    """Allowlist a thread, append the registration log, and queue one handoff FYI."""
    reason = trim(reason, 300)
    note = f"{SELFREG_PREFIX} by {by} {now_dt():%Y-%m-%d %H:%M} ({action}): {reason}"
    al = al_load()
    if tid not in al.setdefault("thread_ids", []): al["thread_ids"].append(tid)
    al.setdefault("thread_notes", {})[tid] = note
    jsave(p("allowlist.json"), al)
    rec = {"at": iso(), "by": by, "agent": resolve_agent(load_cfg(), by), "account": acct, "action": action, "thread": tid,
           "url": f"https://ampcode.com/threads/{tid}", "title": title or "", "reason": reason}
    with _loglock, open(selfreg_log_path(), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    q = selfreg_heads_up(tid, by, acct, reason, title)
    log("self_register", by=by, account=acct, action=action, thread=tid, reason=reason, title=title, heads_up=q)
    return note


def selfreg_heads_up(tid, by, acct, reason, title=None):
    """Queue one FYI row for handoff_bot. The operation writes local database rows only."""
    target = handoff_bot()
    if not target:
        return "skip:no-handoff"
    c = db(); t = now_ts()
    line = f"FYI, not a decision: {by} self-registered this Amp thread. Reason: {trim(reason, 200)}"
    cur = c.execute("INSERT OR IGNORE INTO events(key,thread_id,account,kind,title,line,last_text,source,created_at,created_ts,activity_ts) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (f"{tid}|selfreg|{slug(by)}", tid, acct, "selfreg", title or tid, line, "", "self-register", iso(), t, t))
    if cur.rowcount == 0: return "skip:dup"
    c.execute("INSERT OR IGNORE INTO outbox(event_id,bot,thread_id,status,created_ts,not_before) VALUES(?,?,?,'pending',?,?)", (cur.lastrowid, target, tid, t, t))
    return "queued"


def cmd_selfreg(a):
    """Read-only list of self-registrations (newest last)."""
    since = now_ts() - parse_since(a.since or "24h")
    out = []
    try:
        for l in open(selfreg_log_path()):
            try: r = json.loads(l)
            except ValueError: continue
            if (parse_iso_ts(r.get("at", "")) or 0) >= since: out.append(r)
    except OSError: pass
    if a.json: print(json.dumps(out, ensure_ascii=False, indent=1)); return
    if not out: print("no self-registrations in that window"); return
    for r in out: print(f"{r['at']}  {r['by']:<22} {r['action']:<8} {r['thread']}  {trim(r.get('title') or '', 50)}  reason: {r['reason']}")


def parse_since(s):
    m = re.fullmatch(r"(\d+)\s*([mhd])", (s or "24h").strip().lower())
    if not m: sys.exit("--since must look like 90m, 24h or 3d")
    return int(m.group(1)) * {"m": 60, "h": 3600, "d": 86400}[m.group(2)]


def cmd_start(a):
    msg = read_prompt(a)
    mapped = bot_login(a.by)
    acct = configured_account(a.account or mapped)
    if not acct:
        sys.exit("need --account, or a bot_logins entry in config.json for --by")
    if mapped and a.account and account_slug(a.account) != account_slug(mapped):
        refuse(a.by, "start", a.account, f"{a.by} may only use the {mapped} account")
    space = space_for_arg(getattr(a, "space", None)) if getattr(a, "space", None) else None
    if space:
        allowed, why_space = space_label_permission(a.by, action="start")
        if not allowed:
            refuse(a.by, "start", acct, why_space)
    title = a.title or trim(msg, 50)
    prefix = title_prefix_for(a.by, acct)
    if "🤖" not in title: title = f"🤖 {prefix} {title}".strip()
    approval = owner_ok_arg(a)
    ok, why = check_access(a.by, acct, "start", title=title, lane=a.lane, owner_ok=approval, reason=getattr(a, "reason", None))
    if not ok: refuse(a.by, "start", acct, why, title=title)
    selfreg = why.startswith(SELFREG_PREFIX)
    cfg_now = load_cfg()
    mode = getattr(a, "mode", None)
    model = "" if mode else resolve_account_default(cfg_now, acct, "default_model", getattr(a, "model", None))
    allowed = [str(x).strip() for x in (cfg_now.get("allowed_models") or []) if str(x).strip()]
    if model and allowed and model not in allowed:
        sys.exit(f"model {model!r} is not in allowed_models")
    provider = "" if a.local else resolve_account_default(cfg_now, acct, "orb_provider", getattr(a, "orb_provider", None))
    if getattr(a, "dry_run", False):
        print(f"DRY RUN start: allowed ({why}); title {title!r} on {acct}. "
              + ("Would self-register the new thread id, log it, and queue an FYI to the configured handoff caller. " if selfreg else "")
              + f"model={model or '<none>'}, orb_provider={provider or '<none>'}. "
              + "No thread started, nothing written."); return
    log("access_ok", by=a.by, action="start", account=acct, why=why, owner_ok=bool(owner_ok_match(approval)), title=title)
    args = ["--no-archive-after-execute", "--title", title]
    if mode: args += ["--mode", mode]
    elif model: args += ["--model", model]
    if getattr(a, "effort", None): args += ["--effort", a.effort]
    labels = list(getattr(a, "label", None) or [])
    if space:
        args += ["--space", space["value"]]
        if space["label"] not in labels:
            labels.append(space["label"])
    if getattr(a, "project", None):
        args += ["--project", a.project]
    elif space and space["project"]:
        args += ["--project", space["project"]]
    for lb in labels: args += ["-l", lb]
    cwd = getattr(a, "dir", None) or "/tmp"
    if a.local:
        new_args = ["threads", "new"] + (["--space", space["value"]] if space else [])
        rc, out, err = amp(acct, new_args, cwd=cwd)
        tid = parse_tid(out + err)
        logf = p(f"run-{tid}.log")
        continue_args = [AMP_BIN, "threads", "continue", tid, "--no-archive-after-execute"]
        if space: continue_args += ["--space", space["value"], "-l", space["label"]]
        continue_args += ["-x", msg]
        spawn_locked(acct, continue_args, op="local-run",
                     ready=lambda pr: os.path.getsize(logf) > 0, cwd=cwd, stdout=open(logf, "w"), stderr=subprocess.STDOUT, start_new_session=True)
    else:
        if provider: args += ["--orb-provider", provider]
        else:
            print("NOTE: no orb_provider in config or --orb-provider; Amp will use the workspace Default Orb (set Workspace Settings → Orbs, or put the provider name in config.json).", file=sys.stderr)
        args += ["--visibility", "workspace"]
        rc, out, err = amp(acct, ["-ox", msg] + args, timeout=120, cwd=cwd)
        if rc != 0: sys.exit(f"amp start failed rc={rc}: {(err or out).strip()[:300]}")
        tid = parse_tid(out)
    if account_slug(acct) in selfreg_accounts():
        if selfreg: self_register(tid, a.by, acct, "start", a.reason, title=title)
        else:
            al = al_load()
            if tid not in al.setdefault("thread_ids", []): al["thread_ids"].append(tid)
            al.setdefault("thread_notes", {})[tid] = f"auto-added on start by {a.by} {now_dt():%Y-%m-%d %H:%M} ({why})"
            jsave(p("allowlist.json"), al)
    vis_ok, vis_detail = ensure_workspace_visibility(acct, tid)
    subscribe_after(tid, acct, a.by, a.note or "started by " + a.by)
    record_thread_starter(tid, a.by)
    log("start", by=a.by, account=acct, thread=tid, title=title, executor="local" if a.local else "orb",
        visibility_ok=vis_ok, visibility=vis_detail)
    print(f"started {tid} https://ampcode.com/threads/{tid} on {acct}; {a.by} is subscribed")
    if vis_ok:
        print(f"visibility: workspace (verified)")
    else:
        print(f"WARNING: VISIBILITY NOT WORKSPACE: {vis_detail}. Open the thread's Share dialog and set General Access to your workspace.", file=sys.stderr)


def thread_visibility(acct, tid, timeout=120):
    """Read a thread's Amp visibility from `amp threads export` JSON: meta.visibility (private|unlisted|workspace|group)."""
    rc, out, err = amp(acct, ["threads", "export", tid], timeout=timeout)
    if rc != 0:
        return None, f"export failed rc={rc}: {scrub(err or out, 200)}"
    try:
        data = json.loads(out)
        vis = (data.get("meta") or {}).get("visibility")
        if not vis:
            return None, "export JSON has no meta.visibility"
        return vis, None
    except Exception as e:
        return None, f"export parse failed: {e}"


WORKSPACE_VISIBILITIES = ("workspace", "thread_workspace_shared")


def ensure_workspace_visibility(acct, tid):
    """After start: `amp threads share T-… --visibility workspace`, then verify workspace visibility.
    Amp CLI exports workspace visibility as 'thread_workspace_shared' (or 'workspace').
    The thread is already created; a failure here is a warning, not a rollback. -> (ok, detail)."""
    rc, out, err = amp(acct, ["threads", "share", tid, "--visibility", "workspace"], timeout=60)
    if rc != 0:
        log("visibility_share_failed", account=acct, thread=tid, detail=scrub(err or out, 200))
        return False, f"amp threads share --visibility workspace failed: {scrub(err or out, 200)}"
    vis, verr = thread_visibility(acct, tid)
    if verr:
        log("visibility_unverified", account=acct, thread=tid, detail=verr)
        return False, f"share ran but visibility could not be verified: {verr}"
    if vis not in WORKSPACE_VISIBILITIES:
        log("visibility_not_workspace", account=acct, thread=tid, visibility=vis)
        return False, f"after share, visibility is {vis!r}, not 'workspace'"
    return True, vis


def subscribe_after(tid, acct, by, note):
    # immediate=False: start/continue just sent a prompt, so a still-'finished' export is the OLD turn; never wake on it
    ns = argparse.Namespace(thread=tid, by=by, account=acct, once=False, note=note, goal=None, stall_minutes=None, immediate=False)
    cmd_subscribe(ns)


def record_thread_starter(tid, by):
    """Record the caller that started a thread for later local label checks."""
    db().execute("UPDATE threads SET starter_bot=? WHERE thread_id=?", (slug(by), tid))


# ---------------------------------------------------------------- send-now
# `continue --now`: put the message into a BUSY thread as a steering message (delivered after the agent's current step) instead of
# queueing it until the whole turn ends. Mechanism: Amp's documented plugin API PluginThread.appendUserMessage(msg, {steer: true}),
# run by a project plugin (scripts/amp_sendnow/.amp/plugins/sendnow.ts) right after it loads in a short interactive
# `amp threads continue <T>` observer session (pty) that sends NO message of its own. Amp marks such messages meta.steer=true (the same
# flag the web UI sets. Idle thread -> plain continue. Gated by config send_now_enabled (default False) until
# one live validation; while off, a busy --now falls back to the normal queued continue and says so.
SENDNOW_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "amp_sendnow")
SENDNOW_DEFAULT_EXECUTORS = ("sandbox",)   # orb threads; a box-local (-x) executor thread is never driven by a second CLI


def _norm_text(t): return re.sub(r"\s+", " ", t or "").strip()


def sendnow_plan(cfg, s):
    """-> (mode, why). mode: 'idle' (plain continue), 'steer' (send-now), 'queued-fallback' (normal queued continue)."""
    if s.get("state") != "working": return "idle", f"thread is {s.get('state')}, not mid-turn: --now acts like a normal continue"
    enabled = bool(policy_value(cfg, "send_now_enabled", False))
    if not enabled:
        return "queued-fallback", "send-now is not enabled yet (state/amp-watch/config.json send_now_enabled); sent queued as before"
    ex = s.get("executor") or ""
    if ex not in tuple(cfg.get("send_now_executors") or SENDNOW_DEFAULT_EXECUTORS):
        return "queued-fallback", f"thread executor {ex or 'unknown'!r} is not an orb; send-now only drives orb threads, so it was sent queued"
    return "steer", "thread is mid-turn: steering message, delivered after the agent's current step"


def find_user_msg(acct, tid, text, since_ts):
    """Read-only export: newest user message with this exact text created at/after since_ts. -> {found, steer, message_id} or {error}."""
    rc, out, err = amp(acct, ["threads", "export", tid], timeout=240)
    if rc != 0: return {"error": (err or out or f"rc={rc}").strip()[:200]}
    try: msgs = (json.loads(out) or {}).get("messages") or []
    except ValueError: return {"error": "bad json from export"}
    want = _norm_text(text)
    for m in reversed(msgs):
        if m.get("role") != "user": continue
        ts = parse_iso_ts(m.get("createdAt") or "") or 0
        if ts and ts < since_ts - 5: break
        if _norm_text(text_of(m)) == want:
            return {"found": True, "steer": bool((m.get("meta") or {}).get("steer")), "message_id": m.get("messageId")}
    return {"found": False}


def _pty_pump(fd, wait=0.3):
    """Drain the TUI's pty output and answer its terminal queries (cursor position, device attributes). -> True once the pty is closed."""
    try: r, _, _ = select.select([fd], [], [], wait)
    except (OSError, ValueError): return True
    if not r: return False
    try: d = os.read(fd, 65536)
    except OSError: return True
    if not d: return True
    try:
        if b"\x1b[6n" in d: os.write(fd, b"\x1b[1;1R")
        if b"\x1b[c" in d: os.write(fd, b"\x1b[?62;22c")
    except OSError: return True
    return False


def send_now(acct, tid, msg, timeout_s=None):
    """Steer msg into tid via the send-now plugin. -> dict(result=..., detail=...). result:
    'steered' | 'delivered' (in transcript, not flagged steer) | 'accepted' (Amp accepted it, not in the transcript yet) |
    'not-attempted' (plugin never reached the append: safe to fall back) | 'ambiguous' (append started/failed: do NOT resend)."""
    cfg = load_cfg(); timeout_s = timeout_s or int(cfg.get("send_now_timeout_s", 60))
    os.makedirs(p("sendnow"), mode=0o700, exist_ok=True)
    rid = uuid.uuid4().hex[:12]
    req, out = p("sendnow", f"req-{rid}.json"), p("sendnow", f"out-{rid}.json")
    fd = os.open(req, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f: json.dump({"thread": tid, "text": msg, "out": out}, f)
    t0 = time.time(); res = None; pid = None; fd = None
    # Proven live Nov 24 8:36 PM: attach the interactive CLI to the thread (observer only, it never runs the thread) under a pty;
    # the plugin appends the steering message right after it loads. `--execute` is refused for orb threads, and
    # `-ox --stream-json-input` is refused ("not supported with a remote executor"), so this is the route that works.
    argv = [AMP_BIN, "threads", "continue", tid]
    try:
        env = amp_env(acct); env["AMP_SENDNOW_REQ"] = req; env["TERM"] = "xterm-256color"   # the plugin is inert without AMP_SENDNOW_REQ
        import pty, termios, struct
        with acct_lock(acct, op="send-now"):   # covers the auth/startup window, like spawn_locked
            pid, fd = pty.fork()
            if pid == 0:
                try:
                    os.chdir(SENDNOW_DIR); os.execve(AMP_BIN, argv, env)
                finally:
                    os._exit(127)
            try: fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 140, 0, 0))
            except OSError: pass
            while time.time() - t0 < 10 and not os.path.exists(out) and not _pty_pump(fd): pass
        while time.time() - t0 < timeout_s:
            if _pty_pump(fd): break   # child closed the pty (exited)
            try: res = json.load(open(out))
            except (OSError, ValueError): res = None
            if res and res.get("phase") == "done": break
        else:
            try: res = json.load(open(out))
            except (OSError, ValueError): res = None
        if res is None:
            try: res = json.load(open(out))
            except (OSError, ValueError): res = None
    except LockTimeout as e:
        return {"result": "not-attempted", "detail": f"account lock busy: {e}"}
    finally:
        if pid:
            for k in (b"\x03", b"\x03"):   # Ctrl+C Ctrl+C quits the TUI
                try: os.write(fd, k); time.sleep(0.3)
                except OSError: break
            for sig, wait_s in ((signal.SIGTERM, 3), (signal.SIGKILL, 3)):
                try:
                    if os.waitpid(pid, os.WNOHANG)[0]: break
                    os.kill(pid, sig)
                except OSError: break
                t1 = time.time()
                while time.time() - t1 < wait_s:
                    try:
                        if os.waitpid(pid, os.WNOHANG)[0]: break
                    except OSError: break
                    time.sleep(0.1)
                else: continue
                break
        if fd is not None:
            try: os.close(fd)
            except OSError: pass
        for f in (req,):
            try: os.remove(f)
            except OSError: pass
    if not res:
        return {"result": "not-attempted", "detail": "plugin never reached the append; nothing sent"}
    try: os.remove(out)
    except OSError: pass
    if res.get("phase") != "done": return {"result": "ambiguous", "detail": "append started but did not finish in time"}
    if not res.get("ok"): return {"result": "ambiguous", "detail": "append failed: " + str(res.get("error"))[:200]}
    v = find_user_msg(acct, tid, msg, t0)
    if v.get("found"): return {"result": "steered" if v.get("steer") else "delivered", "detail": f"message {v.get('message_id')} steer={v.get('steer')}"}
    return {"result": "accepted", "detail": "Amp accepted the steering message; it lands after the agent's current step" + (f" (verify read failed: {v['error']})" if v.get("error") else "")}


SEND_CHOICE_HELP = ("continue needs a send choice: --queue or --steer (alias --now).\n"
                    "  --queue : follow-ups and anything that can wait; delivered when the agent's current turn ends.\n"
                    "  --steer : a correction or context that changes the work in progress; delivered after the agent's current step.\n"
                    "  Idle/finished thread: the message goes immediately either way. If send-now is off (or the thread is box-local), "
                    "--steer on a busy thread falls back to queue and says so.")


def send_choice(a):
    """-> 'steer' | 'queue'; exits 2 with the explanation when neither (or both) was given. No Amp call before this."""
    steer, q = bool(getattr(a, "steer", False) or getattr(a, "now", False)), bool(getattr(a, "queue", False))
    if steer and q:
        print(("REFUSED: pick ONE of --queue or --steer.\n" if steer else "REFUSED: ") + SEND_CHOICE_HELP, file=sys.stderr)
        log("refused", by=getattr(a, "by", None), action="continue", reason="missing/both --queue/--steer", thread=getattr(a, "thread", None))
        sys.exit(2)
    if not steer and not q and not policy_value(load_cfg(), "require_send_choice", True):
        return "queue"
    if not steer and not q:
        print("REFUSED: " + SEND_CHOICE_HELP, file=sys.stderr)
        log("refused", by=getattr(a, "by", None), action="continue", reason="missing send choice", thread=getattr(a, "thread", None))
        sys.exit(2)
    return "steer" if steer else "queue"


def apply_space_label(acct, tid, space, timeout=60):
    """Attach a space label after a send-now observer has acted."""
    if not space:
        return True, ""
    rc, out, err = amp(acct, ["threads", "label", tid, space["label"]], timeout=timeout)
    if rc != 0:
        detail = scrub(err or out or f"rc={rc}", 200)
        log("space_label_failed", level="warn", account=acct, thread=tid, label=space["label"], detail=detail)
        return False, detail
    _record_space_cache(space, acct, tid)
    return True, ""


def _space_label_account(tid, by, requested=None, cfg=None):
    """Resolve a label account locally in explicit, known-thread, mapped order."""
    cfg = load_cfg() if cfg is None else cfg
    configured = cfg_accounts(cfg)
    configured_keys = {account_slug(value) for value in configured}
    if requested:
        acct = configured_account(requested, cfg)
        if account_slug(acct) not in configured_keys:
            return None, f"{requested} is not a configured account"
    else:
        known = find_account(tid)
        if known:
            acct = configured_account(known, cfg)
            if account_slug(acct) not in configured_keys:
                return None, f"known account {known} is not configured"
        else:
            mapped = bot_login(by, cfg)
            if not mapped:
                return None, "need --account, a known thread account, or a bot_logins entry for --by"
            acct = configured_account(mapped, cfg)
            if account_slug(acct) not in configured_keys:
                return None, f"mapped account {mapped} is not configured"
    mapped = bot_login(by, cfg)
    if mapped and account_slug(acct) != account_slug(mapped):
        return None, f"{by} may only use the {mapped} account"
    return acct, None


def cmd_space_label(a):
    """Apply one configured space label after local permission checks."""
    if not getattr(a, "thread", None) or not getattr(a, "space", None) or not getattr(a, "by", None):
        sys.exit("space label needs --thread, --space, and --by")
    cfg = load_cfg()
    tid = parse_tid(a.thread)
    space = space_for_arg(a.space, cfg)
    acct, account_error = _space_label_account(tid, a.by, getattr(a, "account", None), cfg)
    if account_error:
        refuse(a.by, "space label", acct or getattr(a, "account", None) or "<account>", account_error, thread=tid)
    allowed, why = space_label_permission(a.by, tid=tid, action="label", cfg=cfg)
    if not allowed:
        refuse(a.by, "space label", acct, why, thread=tid)
    labeled, detail = apply_space_label(acct, tid, space)
    if not labeled:
        sys.exit(f"space label failed for {tid} on {acct}: {detail}")
    log("space_label", by=a.by, account=acct, thread=tid, label=space["label"], why=why)
    print(f"labeled {tid} on {acct} with {space['label']}")


def cmd_continue(a):
    choice = send_choice(a)
    tid = parse_tid(a.thread)
    enforce_mapped_login(a.by, getattr(a, "account", None), "continue")
    acct = configured_account(a.account or find_account(tid))
    enforce_mapped_login(a.by, acct, "continue")
    space = space_for_arg(getattr(a, "space", None)) if getattr(a, "space", None) else None
    if space:
        allowed, why_space = space_label_permission(a.by, tid=tid, action="continue")
        if not allowed:
            refuse(a.by, "continue", acct or "<account>", why_space, thread=tid)
    # Dry-run is a local policy check. It must never snapshot or probe account
    # discovery, since both paths invoke Amp when an account is unavailable.
    if getattr(a, "dry_run", False):
        s = {"tid": tid, "title": tid, "state": "unknown", "executor": ""}
    elif acct:
        s = snapshot(acct, tid)
        if "error" in s:
            error = str(s.get("error") or "unknown error").strip()[:200]
            busy = error.lower() == "timeout" or "busy" in error.lower()
            log("continue_unreadable", account=acct, thread=tid, busy=busy, error=error)
            label = "BUSY" if busy else "FAILED"
            print(f"{label}: could not read {tid} on the {acct} account ({error}). NOTHING WAS SENT.\n"
                  "Wait a few minutes, `read` the thread to check, then rerun the same continue.", file=sys.stderr)
            raise SystemExit(75 if busy else 1)
    else:
        acct, s, _errors = detect_account_result(tid, a.by)
        if not s:
            print(f"cannot read {tid} on any account; nothing was sent.", file=sys.stderr)
            raise SystemExit(1)
    approval = owner_ok_arg(a)
    ok, why = check_access(a.by, acct, "continue", title=s["title"], tid=tid, lane=None, owner_ok=approval, reason=getattr(a, "reason", None))
    if not ok: refuse(a.by, "continue", acct, why, thread=tid)
    selfreg = why.startswith(SELFREG_PREFIX)
    msg = read_prompt(a)
    now = choice == "steer"
    cfg_now = load_cfg()
    model = resolve_account_default(cfg_now, acct, "default_model", getattr(a, "model", None))
    allowed = [str(x).strip() for x in (cfg_now.get("allowed_models") or []) if str(x).strip()]
    if model and allowed and model not in allowed:
        sys.exit(f"model {model!r} is not in allowed_models")
    mode, mode_why = sendnow_plan(cfg_now, s) if now else ("", "")
    if getattr(a, "dry_run", False):
        if s["state"] == "unknown":
            # The dry-run path intentionally has no Amp snapshot. Keep the
            # report useful by spelling out both possible immediate outcomes
            # while making the unavailable state explicit.
            if now:
                dry_send = "SEND NOW (steer); send immediately (thread idle)"
                dry_reason = "thread state unavailable during local dry-run"
            else:
                dry_send = "queued until the current turn ends"
                dry_reason = "thread state unavailable during local dry-run"
        elif now:
            dry_send = "SEND NOW (steer)" if mode == "steer" else ("send immediately (thread idle)" if mode == "idle" else "fall back to QUEUE")
            dry_reason = mode_why
        else:
            dry_send = "queued until the current turn ends" if s["state"] == "working" else "sent immediately (thread idle)"
            dry_reason = ""
        print(f"DRY RUN continue {tid} on {acct} ({trim(s['title'], 60)!r}, {s['state']}): allowed ({why}). "
              + ("Would self-register it, log it, and queue an FYI to the configured handoff caller. " if selfreg else "")
              + (f"--steer: would {dry_send}: {dry_reason}. " if now
                 else f"--queue: {dry_send}. {dry_reason + '. ' if dry_reason else ''}")
              + f"model={model or '<none>'}, orb_provider=<none>. "
              + "Nothing continued, nothing written."); return
    if selfreg: self_register(tid, a.by, acct, "continue", a.reason, title=s["title"])
    log("access_ok", by=a.by, action="continue", account=acct, why=why, owner_ok=bool(owner_ok_match(approval)), thread=tid, send_choice=choice)
    sn = None
    if mode == "steer":
        r = send_now(acct, tid, msg)
        log("send_now", by=a.by, account=acct, thread=tid, result=r["result"], detail=r["detail"])
        if r["result"] == "ambiguous":
            subscribe_after(tid, acct, a.by, "send-now by " + a.by)
            log("continue", by=a.by, account=acct, thread=tid, send_now="ambiguous")
            print(f"SEND-NOW UNCERTAIN for {tid}: {r['detail']}. Do NOT resend blindly: `read` the thread first; if your message is not there, "
                  f"run the same continue without --now (it will queue).", file=sys.stderr); sys.exit(4)
        if r["result"] == "not-attempted":
            mode, mode_why = "queued-fallback", "send-now could not start (" + r["detail"] + "); fell back to queue"
        else:
            sn = r
            if space:
                labeled, label_detail = apply_space_label(acct, tid, space)
                if not labeled:
                    print(f"WARNING: message sent but could not apply {space['label']} to {tid}: {label_detail}", file=sys.stderr)
    if sn is None:
        if a.local: args = ["threads", "continue", tid, "--no-archive-after-execute"]
        else: args = ["threads", "continue", tid, "--no-archive-after-execute"]
        if model: args += ["--model", model]
        if space: args += ["--space", space["value"], "-l", space["label"]]
        args += ["-x", msg] if a.local else ["-ox", msg]
        rc, out, err = amp(acct, args, timeout=180)
        if rc != 0: sys.exit(f"amp continue failed rc={rc}: {(err or out).strip()[:300]}")
    subscribe_after(tid, acct, a.by, "continued by " + a.by)
    stall_resolve(tid, a.by, "continued", "via amp_watch.py continue --" + choice)
    marker = ("steer:" + sn["result"]) if sn else (mode or None)
    log("continue", by=a.by, account=acct, thread=tid, send_choice=choice, send_now=marker)
    if sn: print(f"SENT NOW into {tid} on {acct} ({sn['result']}: {sn['detail']}); {a.by} is subscribed")
    elif now: print(f"continued {tid} on {acct} ({'sent immediately, thread idle' if mode == 'idle' else 'QUEUED (steer fell back to queue)'}: {mode_why}); {a.by} is subscribed")
    else: print(f"continued {tid} on {acct} (--queue: {'queued until the current turn ends' if s['state'] == 'working' else 'thread idle, sent immediately'}); {a.by} is subscribed")


def cmd_read(a):
    tid = parse_tid(a.thread)
    by = getattr(a, "by", None)
    mapped = bot_login(by) if by else None
    if mapped and a.account and account_slug(a.account) != account_slug(mapped):
        sys.exit(f"{by} may only read the {mapped} account")
    if mapped:
        accts = [configured_account(mapped)]
    elif by and not a.account:
        sys.exit(f"{by} has no bot_logins entry; refusing to read {tid} on every login")
    elif a.account:
        accts = [configured_account(a.account)]
        known = True
    elif find_account(tid):
        accts = [configured_account(find_account(tid))]
        known = True
    else:
        accts = list(reversed(cfg_accounts()))
        known = False
    if mapped:
        known = True
    last = "unknown error"
    for acct in dict.fromkeys(x for x in accts if x):
        rc, out, err = amp(acct, ["threads", "markdown", tid], timeout=90)
        if rc == 0 and (out or "").strip(): sys.stdout.write(out); return
        last = "(empty output)" if rc == 0 and not (out or "").strip() else ((err or out or "").strip()[:300] or "(empty output)")
        if known and rc == 125:
            print(f"BUSY: could not read {tid} on the {acct} account ({last}); the account's login lock is busy with other Amp calls (device-login account). Retry in a few minutes.", file=sys.stderr)
            raise SystemExit(125)
        if known and rc == 124:
            print(f"BUSY: could not read {tid} on the {acct} account ({last}); `amp threads markdown` took over 90 s (very large thread). Don't loop reads on it; use `status`/wakes, or retry later.", file=sys.stderr)
            raise SystemExit(124)
        if known:
            print(f"cannot read {tid} on the {acct} account: {last}", file=sys.stderr)
            raise SystemExit(1)
    print(f"cannot read {tid} on any account: {last}", file=sys.stderr)
    raise SystemExit(1)


# ---------------------------------------------------------------- status / inbox / allowlist
def watcher_healthy(alive, hb_age_s, streams, quiet_s):
    """True only if the daemon is up, the heartbeat is fresh, every account login works, and each stream is connected with a recent line.
    A DOWN or stale stream (last line older than stream_quiet_s) is UNHEALTHY even when the heartbeat is still being written."""
    if not alive or hb_age_s is None or hb_age_s >= 90:
        return False
    for s in streams.values():
        age = s.get("last_line_age_s")
        if s.get("login") != "ok" or not s.get("connected") or age is None or age > quiet_s:
            return False
    return True


def cmd_status(a):
    c = db(); t = now_ts(); cfg = load_cfg()
    pid = None
    try: pid = int(open(p("daemon.pid")).read())
    except Exception: pass
    alive = bool(pid and os.path.exists(f"/proc/{pid}") and "amp_watch.py" in open(f"/proc/{pid}/cmdline").read().replace("\0", " "))
    hb = None
    try: hb = t - int(open(p("heartbeat")).read())
    except Exception: pass
    streams = {}
    for r in c.execute("SELECT * FROM streams"):
        streams[r["account"]] = {"connected": bool(r["connected"]) and alive, "last_line_age_s": int(t - r["last_line_ts"]) if r["last_line_ts"] else None,
                                 "restarts": r["restarts"], "lines": r["lines"], "last_error": r["last_error"],
                                 "login": "EXPIRED" if os.path.exists(p(f"login-expired.{r['account']}")) else "ok",
                                 "auth": auth_mode(r["account"]), "amp_lock": amp_lock_status(r["account"], cfg)}
    for acct in cfg["accounts"]:
        streams.setdefault(acct, {"connected": False, "login": "EXPIRED" if os.path.exists(p(f"login-expired.{acct}")) else "ok",
                                  "auth": auth_mode(acct), "amp_lock": amp_lock_status(acct, cfg)})
    nsubs = c.execute("SELECT COUNT(*) n FROM subs").fetchone()["n"]
    open_threads = c.execute("SELECT COUNT(DISTINCT s.thread_id) n FROM subs s LEFT JOIN threads t ON t.thread_id=s.thread_id WHERE t.state IS NULL OR t.state IN ('working','unknown')").fetchone()["n"]
    old = c.execute("SELECT MIN(created_ts) m, COUNT(*) n FROM outbox WHERE status IN ('pending','sending')").fetchone()
    inbox = {}
    if os.path.isdir(p("inbox")):
        for f in os.listdir(p("inbox")):
            if f.endswith(".jsonl"): inbox[f[:-6]] = sum(1 for _ in open(p("inbox", f)))
    hold = hold_info()
    st = {"daemon": {"alive": alive, "pid": pid, "heartbeat_age_s": int(hb) if hb is not None else None},
          "hold": ({"on": True, "reason": hold["reason"], "since": hold["since"], "held_wakes_by_bot": held_counts(), "exempt": hold_exempt_names()} if hold else {"on": False}),
          "login_alerts": {a_: os.path.exists(alert_file(a_)) for a_ in cfg_accounts() if os.path.exists(alert_file(a_))},
          "healthy": watcher_healthy(alive, int(hb) if hb is not None else None, streams, cfg["stream_quiet_s"]),
          "streams": streams, "subscriptions": nsubs, "open_subscribed_threads": open_threads,
          "undelivered": old["n"], "oldest_undelivered_age_s": int(t - old["m"]) if old["m"] else None,
          "last_reconcile": kv_get("last_reconcile"), "handoff_inbox_unread": inbox.get(slug(handoff_bot()), 0) if handoff_bot() else 0, "inbox_files": inbox,
          "events_log": p("events.jsonl"), "logs_dir": LOGS_DIR(), "wal_kb": _fsize(p("amp-watch.db-wal")) // 1024, "db_kb": _fsize(p("amp-watch.db")) // 1024}
    fv = followed_view()
    st["idle_followed"] = sum(1 for x in fv if x["idle"])
    sb = {}; off = {}; sbc = cfg.get("stall_bots", "*")
    en = (lambda b: True) if sbc == "*" else (lambda b, _s={slug(x) for x in (sbc or [])}: slug(b) in _s)
    for x in fv:
        if x["stall"] in ("STALLED", "STALLED (due now)", "REOPEN (claim not seen)"):
            d = sb if en(x["bot"]) else off; d[x["bot"]] = d.get(x["bot"], 0) + 1
    st["stalled_by_bot"] = sb; st["stalled_not_enabled_by_bot"] = off; st["stall_bots"] = sbc
    if a.json: print(json.dumps(st, indent=1)); return
    print(f"amp_watch: {'HEALTHY' if st['healthy'] else 'UNHEALTHY'} | daemon {'up pid ' + str(pid) if alive else 'DOWN'} | heartbeat {st['daemon']['heartbeat_age_s']}s ago")
    for acct, s in streams.items():
        print(f"  stream {acct:<9} {'connected' if s.get('connected') else 'DOWN':<10} last line {s.get('last_line_age_s')}s ago, restarts {s.get('restarts')}, login {s['login']}, auth {s.get('auth') or auth_mode(acct)}, {s.get('amp_lock') or amp_lock_status(acct, cfg)}")
    print(f"  subscriptions {nsubs}, open threads {open_threads}, undelivered {old['n']}"
          + (f" (oldest {int((t - old['m']))}s)" if old["m"] else "") + f", last reconcile {st['last_reconcile']}")
    if hold:
        hc = held_counts(); ex = hold_exempt_names()
        print(f"  HOLD ON since {hold['since']}: {hold['reason']} | held wakes: " + (", ".join(f"{b} {n}" for b, n in hc.items()) if hc else "none")
              + " | exempt: " + (", ".join(ex) if ex else "none")
              + " (events still recorded; exempt bots still get normal wakes; release with: amp_watch.py release)")
    if st["login_alerts"]: print(f"  login alert files: {', '.join('ALERT-login-expired.' + a_ for a_ in st['login_alerts'])} (see {STATE})")
    if inbox: print(f"  inbox files (bots with no webhook): {inbox}")
    if st["idle_followed"]:
        print(f"  idle followed threads (open, not running): {st['idle_followed']}; STALLED unresolved: "
              + (", ".join(f"{b} {n}" for b, n in st["stalled_by_bot"].items()) if st["stalled_by_bot"] else "none")
              + (f"; would stall but bot not in stall_bots: " + ", ".join(f"{b} {n}" for b, n in st["stalled_not_enabled_by_bot"].items()) if st["stalled_not_enabled_by_bot"] else "")
              + " (details: amp_watch.py idle / stalled)")


def cmd_hold(a):
    now = now_dt(); old = hold_info()
    if old:
        old["reason"] = a.reason; jsave(hold_path(), old)
        log("hold", reason=a.reason, since=old.get("since"), note="HOLD already on; reason updated", held=held_counts())
        print(f"already on HOLD since {old.get('since')}; reason updated: {a.reason}"); return
    os.makedirs(STATE, exist_ok=True)
    jsave(hold_path(), {"reason": a.reason, "since": iso(now), "since_ts": now.timestamp(), "by": os.environ.get("USER", "?")})
    kv_set("hold_on", "1")
    hc = held_counts()
    log("hold", reason=a.reason, since=iso(now), held=hc, exempt=hold_exempt_names(), note="wakes paused for non-exempt bots; daemon keeps streaming and recording events")
    print(f"HOLD ON since {iso(now)}: {a.reason}. Events keep recording; wakes paused for callers not on HOLD_EXEMPT until amp_watch.py release")


def cmd_release(a):
    h = hold_info()
    if not h: print("not on HOLD"); return
    hc = held_counts()
    kv_set("hold_on", "0"); kv_set("hold_released_ts", now_ts())
    try: os.remove(hold_path())
    except OSError: pass
    log("release", reason=h.get("reason"), since=h.get("since"), held=hc, held_total=sum(hc.values()), note="held wakes delivered batched by the daemon within ~5 s (one wake per bot; exempt bots are not in this batch)")
    print(f"HOLD released (was since {h.get('since')}: {h.get('reason')}). Held wakes: " + (", ".join(f"{b} {n}" for b, n in hc.items()) if hc else "none")
          + ". The daemon delivers them within ~5 s, batched one wake per bot (exempt bots are not in this batch).")


def cmd_report(a):
    import amp_watch_report as rp
    rc = rp.run(a, STATE, configured_timezone())
    if not getattr(a, "json", False):
        idle = [x for x in followed_view() if x["idle"]]
        print(f"\n== Idle followed threads (open, not running): {len(idle)}")
        for x in idle: print("  " + _view_line(x))
    sys.exit(rc)


def cmd_inbox(a):
    name = slug(a.by)
    if not name: sys.exit("inbox --by needs a bot name")
    inbox_dir = os.path.realpath(p("inbox"))
    f = os.path.realpath(os.path.join(inbox_dir, name + ".jsonl"))
    if os.path.dirname(f) != inbox_dir or os.path.basename(f) != name + ".jsonl":
        sys.exit("inbox --by may only read or ack that bot's own inbox")
    unresolved = [x for x in followed_view(a.by) if x["stall"] in ("STALLED", "STALLED (due now)", "REOPEN (claim not seen)")]
    if not os.path.exists(f): print("inbox empty")
    else:
        for l in open(f):
            d = json.loads(l); print(f"[{d.get('at')}] {d.get('type')} {d.get('wake_id') or d.get('event_key')}\n{d.get('summary') or d.get('prompt')}\n")
        if a.ack:
            os.replace(f, f + ".acked-" + now_dt().strftime("%Y%m%d%H%M%S")); print("(acked)")
    if unresolved:
        print(f"\nSTILL MUST-ACT: {len(unresolved)} STALLED thread(s) for {a.by}. Acking the inbox does NOT clear these; resolve each "
              f"(continue / archive + resolve --as archived / resolve --as blocker --text / done --reason):")
        for x in unresolved: print("  " + _view_line(x))


def cmd_exempt(a):
    """Manage callers that may receive wakes while HOLD is active."""
    act = a.action
    cfg = load_cfg()
    if act != "list" and policy_value(cfg, "hold_exemptions_require_owner", True) and not owner_ok_match(owner_ok_arg(a), cfg):
        sys.exit(f"exempt add/remove requires the exact configured {owner_label(cfg)} approval")
    if act != "list" and not admin_caller(getattr(a, "by", None), cfg):
        sys.exit("exempt add/remove requires a configured administrator")
    if act == "list":
        names = hold_exempt_names()
        if not names:
            print(f"no HOLD exemptions (missing or empty HOLD_EXEMPT file); Only {owner_label(cfg)} approval grants exemptions")
        else:
            print("HOLD exemptions:")
            for n in names: print(n)
            print(f"Only {owner_label(cfg)} approval grants exemptions")
        return
    if not a.bot:
        sys.exit("exempt add/remove requires --bot NAME")
    can = roster_bot_name(a.bot)
    if not can:
        sys.exit(f"unknown caller {a.bot!r}; known: {', '.join(sorted(load_cfg()['roster']))}")
    if act == "add":
        names = hold_exempt_names()
        if can in names:
            print(f"{can} is already HOLD-exempt"); return
        _write_hold_exempt(names + [can])
        log("exempt_add", bot=can)
        print(f"HOLD-exempt added: {can}")
        return
    if act == "remove":
        names = hold_exempt_names()
        if can not in names:
            print(f"{can} is not on the HOLD-exempt list"); return
        _write_hold_exempt([n for n in names if n != can])
        log("exempt_remove", bot=can)
        print(f"HOLD-exempt removed: {can}")
        return


def cmd_bots(a):
    import msg_watch as mw
    cfg = load_cfg(); reg = mw.load_registry()["bots"]; keys = mw.load_keys()
    for name, aid in sorted(cfg["roster"].items()):
        b = reg.get(aid) or {}; wid = b.get("webhook_id")
        st = "WAKEABLE" if wid and wid in keys else ("webhook registered but NO KEY in webhook-keys.json" if wid else "no webhook (inbox file only)")
        print(f"{st:<44} {name:<28} {aid}" + (f"  webhook={wid}" if wid else ""))


def cmd_register_bot(a):
    """One-line registry add once a bot has created its webhook routine (same registry msg_watch/deploy_watch use)."""
    import msg_watch as mw
    cfg = load_cfg(); aid = resolve_agent(cfg, a.bot)
    if not aid: sys.exit(f"unknown bot {a.bot!r}; known: {', '.join(sorted(cfg['roster']))}")
    raw_webhook = str(a.webhook_id or "").strip()
    webhook_url = None
    if re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", raw_webhook, re.I):
        webhook_id = raw_webhook.lower()
    else:
        try:
            parsed = urlsplit(raw_webhook)
        except ValueError:
            parsed = None
        final_segment = parsed.path.rstrip("/").rsplit("/", 1)[-1] if parsed else ""
        if not parsed or parsed.scheme not in {"http", "https"} or not parsed.netloc or not re.fullmatch(
            r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", final_segment, re.I
        ):
            sys.exit("--webhook-id must be a UUID or a complete http(s) webhook URL ending in the routine UUID")
        webhook_id = final_segment.lower()
        webhook_url = raw_webhook
    key = None
    if a.key_env:
        k = os.environ.get(a.key_env, "").strip()
        if k.lower().startswith("bearer "): k = k[7:].strip()
        if not k: sys.exit(f"env {a.key_env} is empty")
        key = k
    record = {"webhook_id": webhook_id, "name": a.bot, "routine": a.routine or f"Amp Watch — {a.bot}", "updated": iso()}
    if webhook_url:
        record["url"] = webhook_url
    with mw.Locked():
        mw.commit_bot_registration(aid, record, webhook_id, key)
    if key:
        print(f"stored key from ${a.key_env} in box-local key file (600); not printed")
    have = webhook_id in mw.load_keys()
    log("register_bot", bot=a.bot, agent=aid, webhook=webhook_id, key_present=have)
    print(f"registered {a.bot} ({aid}) -> webhook {webhook_id}; key present in webhook-keys.json: {have}")
    if not have: print("NOTE: no sender key for that webhook yet; wakes stay inbox-only until it appears (platform-synced file).")
    if a.test:
        cfg = load_cfg()
        if policy_value(cfg, "live_tests_require_owner_ok", True) and not owner_ok_match(owner_ok_arg(a), cfg):
            sys.exit(f"live wake tests require the exact configured {owner_label(cfg)} approval")
        if not have: sys.exit("cannot test-wake without the key")
        payload = {"type": "amp_watch.test", "source": "amp_watch.py", "event_key": "test-" + uuid.uuid4().hex[:6], "prompt": f"AMP WATCH TEST for {a.bot}: webhook path works. Run `python3 {ROOT}/scripts/amp_watch.py inbox --by '{a.bot}'` (empty is fine) and reply nothing else."}
        payload["summary"] = payload["prompt"]
        ok, final, tr, detail = transport_send(cfg, a.bot, payload); print("test wake:", ok, tr, detail)


def cmd_set_api_key(a):
    """Store a long-lived Amp API key from an env var. Never prints the value. Local file is mode 600; 1Password is best-effort."""
    val = (os.environ.get(a.from_env) or "").strip()
    if not val:
        sys.exit(f"env {a.from_env} is empty or unset")
    meta = aak.store_api_key(a.account, val)
    log("api_key_stored", account=a.account, source_env=a.from_env, length=meta["length"],
        local=meta["local"], local_mode_600=meta["local_mode_600"], op=meta["op"], op_status=meta["op_status"])
    print(f"stored {a.account} api key from ${a.from_env} (length {meta['length']}) in box-local file (600); "
          f"1password: {meta['op_status']}; not printed")
    ok, ident = probe_api_key(a.account)
    print(f"probe: {'ok' if ok else 'FAILED'}" + (f" ({ident})" if ident else "") + f"; auth {auth_mode(a.account)}")
    if ok:
        mark_login(a.account, True)


def probe_api_key(acct):
    """Confirm the resolved key works, isolated from a saved device login. -> (ok, identity_hint). Never returns the key."""
    key = aak.resolve_api_key(acct)
    if not key:
        return False, "no key"
    # Isolated HOME so a leftover device login cannot mask a bad key or the wrong account.
    td = tempfile.mkdtemp(prefix="amp-key-probe-", dir=ROOT)
    try:
        e = _strip_db_env(dict(os.environ))
        e.pop("AMP_API_KEY", None)
        for _v in list(e):
            if _v.startswith("AMP_API_KEY_"):
                e.pop(_v, None)
        e["AMP_API_KEY"] = key
        e["HOME"] = td
        e["XDG_DATA_HOME"] = os.path.join(td, "data")
        e["XDG_CONFIG_HOME"] = os.path.join(td, "config")
        e["XDG_STATE_HOME"] = os.path.join(td, "state")
        e["XDG_CACHE_HOME"] = os.path.join(td, "cache")
        e["AMP_HOME"] = os.path.dirname(os.path.dirname(AMP_BIN))
        e["PATH"] = os.path.dirname(AMP_BIN) + ":" + e.get("PATH", "")
        e["NO_COLOR"] = "1"
        try:
            r = subprocess.run([AMP_BIN, "threads", "list", "--json", "--limit", "1"], env=e,
                               capture_output=True, text=True, timeout=60, cwd="/tmp", stdin=subprocess.DEVNULL)
        except (OSError, subprocess.TimeoutExpired) as ex:
            return False, type(ex).__name__
        if r.returncode != 0:
            return False, scrub((r.stderr or r.stdout or f"rc={r.returncode}").strip(), 120)
        ident = account_email(acct)
        # usage sometimes names the signed-in user; best-effort, secret-free.
        try:
            u = subprocess.run([AMP_BIN, "usage"], env=e, capture_output=True, text=True, timeout=45,
                               cwd="/tmp", stdin=subprocess.DEVNULL)
            line = (u.stdout or "").strip().splitlines()[:1]
            if line:
                # Keep a short first line; scrub in case a token ever appears.
                ident = ident + "; " + scrub(line[0], 80)
        except (OSError, subprocess.TimeoutExpired):
            pass
        return True, ident
    finally:
        try: shutil.rmtree(td, ignore_errors=True)
        except Exception: pass


def cmd_allowlist(a):
    if a.sub != "show":
        by = (getattr(a, "by", None) or "").strip()
        if not admin_caller(by):
            refuse(by or "(no --by)", "allowlist " + a.sub, "<account>",
                   "allowlist changes require a configured administrator. Callers can self-register with --reason.")
    al = al_load()
    if a.sub == "add-thread":
        tid = parse_tid(a.arg)
        if tid not in al.setdefault("thread_ids", []): al["thread_ids"].append(tid)
        if getattr(a, "note", None): al.setdefault("thread_notes", {})[tid] = a.note
        jsave(p("allowlist.json"), al); log("allowlist_add", thread=tid, note=getattr(a, "note", None))
    elif a.sub == "remove-thread":
        tid = parse_tid(a.arg); al["thread_ids"] = [x for x in al.get("thread_ids", []) if x != tid]
        (al.get("thread_notes") or {}).pop(tid, None); jsave(p("allowlist.json"), al); log("allowlist_remove", thread=tid)
    elif a.sub == "remove-lane":
        al["lanes"] = [l for l in al.get("lanes", []) if l.get("name") != a.name]; jsave(p("allowlist.json"), al); log("allowlist_remove_lane", name=a.name)
    elif a.sub == "add-lane":
        al["lanes"].append({"name": a.name, "keywords": a.keyword or [a.name]}); jsave(p("allowlist.json"), al); log("allowlist_add_lane", name=a.name)
    print(json.dumps(al, indent=1, ensure_ascii=False))


def main():
    ap = argparse.ArgumentParser(description="Amp thread watcher"); sub = ap.add_subparsers(dest="cmd", required=True)
    def add(n, **kw): return sub.add_parser(n, **kw)
    def add_owner_approval_flags(parser):
        parser.add_argument("--owner-ok", dest="owner_ok")
    s = add("subscribe"); s.add_argument("--thread", required=True); s.add_argument("--by", required=True); s.add_argument("--account")
    s.add_argument("--once", action="store_true"); s.add_argument("--note")
    s.add_argument("--goal", help="done-state for this follow, e.g. 'deployed+archived' (shown in STALLED wakes)")
    s.add_argument("--stall-minutes", type=int, help="idle minutes before a STALLED must-act wake (default cfg stall_min=20)")
    s = add("unsubscribe"); s.add_argument("--thread", required=True); s.add_argument("--by", required=True)
    s = add("list"); s.add_argument("--by"); s.add_argument("--json", action="store_true")
    s = add("idle"); s.add_argument("--by"); s.add_argument("--json", action="store_true")
    s = add("stalled"); s.add_argument("--by"); s.add_argument("--json", action="store_true")
    s.add_argument("--dry-run", action="store_true", help="no-op (stalled is always read-only); kept for clarity in routines")
    s = add("resolve"); s.add_argument("--thread", required=True); s.add_argument("--by", required=True)
    s.add_argument("--as", dest="as_", required=True, choices=list(RESOLUTIONS)); s.add_argument("--text", help="required for blocker (the blocker) and done (the reason)")
    s = add("done"); s.add_argument("--thread", required=True); s.add_argument("--by", required=True); s.add_argument("--reason", required=True)
    for n in ("start", "continue"):
        s = add(n); s.add_argument("--by", required=True); s.add_argument("--prompt"); s.add_argument("--prompt-file")
        s.add_argument("--lane"); add_owner_approval_flags(s); s.add_argument("--local", action="store_true", help="run -x on this machine instead of an orb")
        s.add_argument("--note")
        s.add_argument("--reason", help="one-line reason; self-registers an unlisted thread on a configured self-registration account")
        s.add_argument("--dry-run", action="store_true", help="check access and print what would happen; no Amp start/continue, nothing written")
        if n == "continue":
            g = s.add_mutually_exclusive_group()
            g.add_argument("--steer", "--now", dest="steer", action="store_true", help="REQUIRED choice (or --queue): a correction or context that changes the "
                           "work in progress; delivered after the agent's current step. Falls back to queue (and says so) when send-now is off")
            g.add_argument("--queue", action="store_true", help="REQUIRED choice (or --steer): follow-ups and anything that can wait; delivered when the "
                           "current turn ends. Idle thread: immediate either way")
        if n == "start":
            s.add_argument("--account"); s.add_argument("--title"); s.add_argument("--mode"); s.add_argument("--model")
            s.add_argument("--effort"); s.add_argument("--project"); s.add_argument("--orb-provider"); s.add_argument("--dir"); s.add_argument("--label", action="append")
            s.add_argument("--space", help="configured space slug, id, or URL")
        else:
            s.add_argument("--thread", required=True); s.add_argument("--account"); s.add_argument("--model"); s.add_argument("--space", help="configured space slug, id, or URL")
    s = add("read"); s.add_argument("--thread", required=True); s.add_argument("--by", help="when set, read only that caller's mapped account")
    s.add_argument("--account")
    s = add("status"); s.add_argument("--json", action="store_true")
    s = add("inbox"); s.add_argument("--by", required=True); s.add_argument("--ack", action="store_true")
    for command in ("spaces", "space"):
        s = add(command, help="configured space searches and labels")
        s.add_argument("action", nargs="?", choices=("list", "threads", "label"), default="list")
        s.add_argument("target", nargs="?", help="space slug, id, or URL (threads action)")
        s.add_argument("--space", help="configured space slug, id, or URL (required for threads)")
        s.add_argument("--thread", help="thread id or URL (required for label)")
        s.add_argument("--by", help="caller label (required for label)")
        s.add_argument("--account", help="search or label only this configured account")
        s.add_argument("--json", action="store_true")
    s = add("allowlist"); s.add_argument("sub", nargs="?", default="show", choices=["show", "add-thread", "add-lane", "remove-thread", "remove-lane"]); s.add_argument("arg", nargs="?")
    s.add_argument("--note", help="add-thread: who approved it and why (kept in thread_notes)")
    s.add_argument("--name"); s.add_argument("--keyword", action="append"); s.add_argument("--lane")
    s.add_argument("--by", help="required for every change: configured administrator (callers self-register via start/continue --reason)")
    s = add("selfreg", help="read-only: recent self-registrations"); s.add_argument("--since", default="24h"); s.add_argument("--json", action="store_true")
    s = add("report"); s.add_argument("--since", default=None, help="window like 24h, 3d, 90m, or 'last' (default 24h)")
    s.add_argument("--since-last", action="store_true", help="since the marker state/amp-watch/last-review"); s.add_argument("--mark", action="store_true", help="update the last-review marker to now")
    s.add_argument("--json", action="store_true")
    add("bots")
    s = add("register-bot"); s.add_argument("--bot", required=True); s.add_argument("--webhook-id", required=True, help="UUID or complete http(s) webhook URL; a full URL is saved in the registry"); s.add_argument("--routine"); s.add_argument("--key-env", help="environment variable holding the routine's webhook key (stored locally, mode 600, never printed)"); s.add_argument("--test", action="store_true", help="send one test wake"); add_owner_approval_flags(s)
    s = add("hold"); s.add_argument("--reason", required=True)
    add("release")
    s = add("exempt", help="HOLD exemptions require configured owner approval; only owner approval grants add/remove",
            description="HOLD exemptions require configured owner approval; only owner approval grants add/remove")
    s.add_argument("action", choices=["add", "remove", "list"], help="add/remove require --bot and --by")
    s.add_argument("--bot", help="caller name, as shown by `amp_watch.py bots`")
    s.add_argument("--by", help="required for add/remove: configured administrator")
    add_owner_approval_flags(s)
    add("login-alert-sweep")
    s = add("set-api-key"); s.add_argument("--account", required=True); s.add_argument("--from-env", required=True, help="environment variable holding the Amp API key (stored locally, mode 600, never printed)")
    add("run"); add("once"); add("check-logins")
    a = ap.parse_args()
    if a.cmd == "run": sys.exit(run_daemon(a))
    if a.cmd == "check-logins":
        for acct in cfg_accounts(): print(acct, "ok" if check_login(acct) else "EXPIRED", auth_mode(acct))
        return
    if a.cmd == "login-alert-sweep":
        r = login_alert_sweep(); print(json.dumps(r) if r else "no login alerts"); return
    fn = {"hold": cmd_hold, "release": cmd_release, "exempt": cmd_exempt, "subscribe": cmd_subscribe, "unsubscribe": cmd_unsubscribe, "list": cmd_list, "start": cmd_start, "continue": cmd_continue,
          "spaces": cmd_spaces, "space": cmd_spaces,
          "read": cmd_read, "status": cmd_status, "idle": cmd_idle, "stalled": cmd_stalled, "resolve": cmd_resolve, "done": cmd_done, "inbox": cmd_inbox, "allowlist": cmd_allowlist, "once": cmd_once, "bots": cmd_bots, "report": cmd_report, "register-bot": cmd_register_bot, "set-api-key": cmd_set_api_key, "selfreg": cmd_selfreg}[a.cmd]
    fn(a)


if __name__ == "__main__":
    main()
