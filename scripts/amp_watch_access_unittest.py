#!/usr/bin/env python3
"""Offline tests for the access fixes: register-bot lock + atomic write, mapped logins, owner_ok, inbox, db env, version string.
No Amp calls and no network. Run: python3 amp_watch_access_unittest.py"""
import argparse, atexit, contextlib, io, json, os, shutil, stat, subprocess, sys, tempfile, time
from _generic_test_support import generic_config

TMP = tempfile.mkdtemp(prefix="aw-ut-")
atexit.register(shutil.rmtree, TMP, ignore_errors=True)
os.environ["AMP_WATCH_DIR"] = os.path.join(TMP, "state")
os.environ["AMP_WATCH_ROOT"] = TMP
os.environ["MSG_WATCH_DIR"] = os.path.join(TMP, "msg")
os.environ["WEBHOOK_KEYS_LOCAL"] = os.path.join(TMP, ".webhook-keys.local.json")
os.environ["WEBHOOK_KEYS"] = os.path.join(TMP, "webhook-keys.json")
for _k in [k for k in os.environ if k.startswith("AMP_API_KEY") or k.startswith("GENERIC_DB_") or k.startswith("PG") or k.startswith("POSTGRES") or "DATABASE_URL" in k]:
    os.environ.pop(_k, None)
os.environ["AMP_API_KEYS_FILE"] = os.path.join(TMP, ".amp-api-keys.local.json")
os.environ["AMP_OP_DISABLED"] = "1"
os.environ["AMP_WATCH_TEST_ROSTER"] = "1"
os.environ["AMP_CRED_ROOT"] = os.path.join(TMP, ".amp")
os.environ["AMP_BIN"] = os.path.join(TMP, "bin", "amp")
os.makedirs(os.path.dirname(os.environ["AMP_BIN"]))
open(os.environ["AMP_BIN"], "w").write("#!/bin/sh\nexit 1\n")
os.chmod(os.environ["AMP_BIN"], 0o755)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import amp_watch as aw
import msg_watch as mw
assert aw.AMP_BIN.startswith(TMP) and mw.STATE.startswith(TMP) and mw.LOCAL_KEYS_FILE.startswith(TMP)
os.makedirs(aw.STATE, exist_ok=True)

FAILS = []
def check(name, cond, extra=""):
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(extra)[:300]) if (extra and not cond) else ""))
    if not cond: FAILS.append(name)

WID = "12345678-1234-4234-8234-123456789abc"
KEY = "zz-register-secret-zz"
json.dump(generic_config(
    bot_logins={"owner": "owner", "example-bot": "example-org", "example-bot-2": "example-workspace"},
    selfreg_accounts=["owner", "example-org", "example-workspace"],
    permissions=[
        {"bot": "example-bot", "accounts": ["example-org"], "mode": "allow"},
        {"bot": "example-bot-2", "accounts": ["example-workspace"], "mode": "allowlist"},
        {"bot": "owner", "accounts": ["owner"], "mode": "owner_ok_only"},
    ],
    owner_ok="",
), open(os.path.join(aw.STATE, "config.json"), "w"))

def cli(fn, **kw):
    out, err = io.StringIO(), io.StringIO(); code = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try: fn(argparse.Namespace(**kw))
        except SystemExit as e: code = e.code if isinstance(e.code, int) else 1
    return code, out.getvalue(), err.getvalue() + ("" if isinstance(getattr(sys, "last", None), int) else "")

# SystemExit("message") puts the text on the exception, not stderr.
def cli_msg(fn, **kw):
    out = io.StringIO(); code, msg = 0, ""
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
        try: fn(argparse.Namespace(**kw))
        except SystemExit as e:
            code = e.code if isinstance(e.code, int) else 1
            msg = e.code if isinstance(e.code, str) else ""
    return code, out.getvalue(), msg

# ---------------------------------------------------------------- register-bot
code, out, msg = cli_msg(aw.cmd_register_bot, bot="Owner", webhook_id="not-a-uuid", key_env=None, routine=None, test=False)
os.environ["AW_REG_KEY"] = KEY
check("bad webhook id writes nothing", code != 0 and "webhook" in (out + msg).lower()
      and not os.path.exists(mw.P("webhooks.json")) and not os.path.exists(mw.LOCAL_KEYS_FILE), out + msg)
code, out, msg = cli_msg(aw.cmd_register_bot, bot="Owner", webhook_id=WID, key_env="AW_REG_KEY", routine=None, test=False)
reg = json.load(open(mw.P("webhooks.json")))
keys = json.load(open(mw.LOCAL_KEYS_FILE))
aid = aw.resolve_agent(aw.load_cfg(), "Owner")
check("register-bot writes registry and key together", code == 0 and reg["bots"][aid]["webhook_id"] == WID and keys["keys"].get(WID) == KEY, out)
check("key file is mode 600 and the value is not printed",
      stat.S_IMODE(os.stat(mw.LOCAL_KEYS_FILE).st_mode) == 0o600 and KEY not in out and KEY not in msg)
check("no temp files left after success", not any(n.startswith("webhooks.json.tmp") or n.endswith(".tmp") for n in os.listdir(mw.STATE)))

FULL_URL = "https://hooks.example.invalid/automations/webhook/" + WID
code, out, msg = cli_msg(aw.cmd_register_bot, bot="Owner", webhook_id=FULL_URL, key_env=None, routine="Owner routine", test=False)
reg = json.load(open(mw.P("webhooks.json")))
check("register-bot preserves a full webhook URL", code == 0 and reg["bots"][aid]["webhook_id"] == WID
      and reg["bots"][aid]["url"] == FULL_URL and FULL_URL not in out and FULL_URL not in msg, out + msg)
before_bad_url = open(mw.P("webhooks.json"), "rb").read()
code, out, msg = cli_msg(aw.cmd_register_bot, bot="Owner", webhook_id="https://hooks.example.invalid/" + WID + "/other?uuid=" + WID, key_env=None, routine=None, test=False)
check("register-bot requires the UUID in the final URL path segment", code != 0 and open(mw.P("webhooks.json"), "rb").read() == before_bad_url, out + msg)

before_reg = open(mw.P("webhooks.json"), "rb").read()
before_keys = open(mw.LOCAL_KEYS_FILE, "rb").read()
orig_replace = mw.os.replace
_fails = {"n": 0}
def boom(src, dst):
    if os.path.abspath(dst) == os.path.abspath(mw.LOCAL_KEYS_FILE):
        _fails["n"] += 1
        if _fails["n"] == 1:
            raise OSError("key replace failed")
    return orig_replace(src, dst)
mw.os.replace = boom
raised = False
try:
    with mw.Locked():
        mw.commit_bot_registration(aid, {"webhook_id": WID, "name": "Owner"}, WID, "other-secret")
except OSError:
    raised = True
finally:
    mw.os.replace = orig_replace
check("key-replace failure rolls back the registry and the key file",
      raised and open(mw.P("webhooks.json"), "rb").read() == before_reg and open(mw.LOCAL_KEYS_FILE, "rb").read() == before_keys)
left = os.listdir(mw.STATE) + os.listdir(TMP)
check("failure leaves no half-written temp", not any(".tmp-" in n or ".restore" in n for n in left), left)

# ---------------------------------------------------------------- mapped login: Owner cannot use another bot's account
CALLS = []
REAL_AMP, REAL_SNAP = aw.amp, aw.snapshot
aw.snapshot = lambda acct, tid, **kw: CALLS.append(("snap", acct)) or {"error": "should not be called"}
aw.amp = lambda acct, args, **kw: CALLS.append(("amp", acct)) or (0, "ok\n", "")
TID = "T-00000000-0000-4000-8000-000000000001"
code, out, err = cli(aw.cmd_continue, by="Owner", thread=TID, account="example-org", prompt=None, prompt_file=None,
                     lane=None, owner_ok=None, local=False, note=None, reason=None, dry_run=False, queue=True, steer=False, now=False)
check("Owner continue on head is refused before any amp call", code == 3 and "owner account" in err and not CALLS, (code, err, CALLS))
code, out, err = cli(aw.cmd_subscribe, thread=TID, by="Owner", account="example-org", once=False, note=None, goal=None, stall_minutes=None, immediate=False)
check("Owner subscribe on head is refused before snapshot", code == 3 and "owner account" in err and not CALLS, (code, err, CALLS))
code, out, msg = cli_msg(aw.cmd_read, thread=TID, by="Owner", account="example-org")
check("Owner read on head is refused before amp", code != 0 and "owner account" in (out + msg) and not CALLS, out + msg)
code, out, msg = cli_msg(aw.cmd_read, thread=TID, by="example-bot", account=None)
check("example-bot read uses only the mapped login", code == 0 and CALLS == [("amp", "example-org")], (code, CALLS, out, msg))
ok, why = aw.check_access("Owner", "example-workspace", "start", title="x", reason="a real reason here")
check("check_access: Owner is not exempt from the mapping", (not ok) and "owner account" in why, why)

# ---------------------------------------------------------------- owner_ok is not a free string
ok, why = aw.check_access("example-bot-3", "example-bot-3", "continue", owner_ok="please let me")
check("free-text --owner-ok does not authorize", not ok and "no matching permission" in why, why)

# ---------------------------------------------------------------- known-account continue/read failures stay on that account
def records():
    try: return [json.loads(line) for line in open(aw.p("events.jsonl")) if line.strip()]
    except OSError: return []

def continue_ns(tid, **kw):
    base = dict(by="example-bot-3", thread=tid, account=None, prompt="synthetic prompt", prompt_file=None,
                local=False, note=None, reason=None, dry_run=False, queue=True, steer=False, now=False,
                owner_ok=None)
    base.update(kw)
    return argparse.Namespace(**base)

saved_snap, saved_detect, saved_amp = aw.snapshot, aw.detect_account_result, aw.amp
T_BUSY = "T-00000000-0000-4000-8000-0000000000c1"
T_FAIL = "T-00000000-0000-4000-8000-0000000000c2"
T_EMPTY_DB = "T-00000000-0000-4000-8000-0000000000c3"
T_EMPTY_FLAG = "T-00000000-0000-4000-8000-0000000000c4"
for _tid in (T_BUSY, T_FAIL, T_EMPTY_DB):
    aw.db().execute("INSERT OR REPLACE INTO threads(thread_id,account) VALUES(?,?)", (_tid, "example-org"))
snapshot_calls, amp_calls = [], []
aw.detect_account_result = lambda *a, **k: (_ for _ in ()).throw(AssertionError("known account must not detect"))
aw.snapshot = lambda acct, tid, **kw: snapshot_calls.append((acct, tid)) or {"error": "timeout" if tid == T_BUSY else "bad json"}
aw.amp = lambda acct, args, **kw: amp_calls.append((acct, args)) or (0, "sent", "")
code, out, msg = cli_msg(aw.cmd_continue, **vars(continue_ns(T_BUSY)))
check("continue known DB timeout is BUSY exit75, sends nothing, and does not detect", code == 75 and "BUSY" in out and "NOTHING WAS SENT" in out
      and snapshot_calls == [("example-org", T_BUSY)] and not amp_calls
      and any(r["event"] == "continue_unreadable" and r.get("account") == "example-org" and r.get("thread") == T_BUSY and r.get("busy") for r in records()),
      (code, out, msg, snapshot_calls, amp_calls))
snapshot_calls.clear(); amp_calls.clear()
code, out, msg = cli_msg(aw.cmd_continue, **vars(continue_ns(T_FAIL)))
check("continue known DB failure is FAILED exit1, sends nothing, and does not detect", code == 1 and "FAILED" in out and "NOTHING WAS SENT" in out
      and snapshot_calls == [("example-org", T_FAIL)] and not amp_calls, (code, out, msg, snapshot_calls, amp_calls))

def read_case(tid, account=None, rc=0, out="", err=""):
    amp_calls.clear()
    aw.amp = lambda acct, args, **kw: amp_calls.append(acct) or (rc, out, err)
    return cli_msg(aw.cmd_read, thread=tid, by=None, account=account)

code, out, msg = read_case(T_EMPTY_DB, out=" \n")
check("read known DB empty output fails without account fallback", code == 1 and "(empty output)" in out and amp_calls == ["example-org"], (code, out, msg, amp_calls))
code, out, msg = read_case(T_EMPTY_FLAG, account="example-org", out="\n\t")
check("read known flag empty output fails without account fallback", code == 1 and "(empty output)" in out and amp_calls == ["example-org"], (code, out, msg, amp_calls))
code, out, msg = read_case(T_EMPTY_DB, rc=125, err="lock busy")
check("read known rc125 is BUSY and does not fall back", code == 125 and "BUSY" in out and amp_calls == ["example-org"], (code, out, msg, amp_calls))
code, out, msg = read_case(T_EMPTY_DB, rc=124, err="timeout")
check("read known rc124 is BUSY and does not fall back", code == 124 and "BUSY" in out and "very large thread" in out and amp_calls == ["example-org"], (code, out, msg, amp_calls))
aw.snapshot, aw.detect_account_result, aw.amp = saved_snap, saved_detect, saved_amp

cfgp = os.path.join(aw.STATE, "config.json")
cfg = json.load(open(cfgp)); cfg["owner_ok"] = "owner-set-token-9"; json.dump(cfg, open(cfgp, "w"))
ok, why = aw.check_access("example-bot-3", "example-bot-3", "continue", owner_ok="please let me")
check("wrong --owner-ok still refused when config has a value", not ok, why)
ok, why = aw.check_access("example-bot-3", "example-bot-3", "continue", owner_ok="owner-set-token-9")
check("exact owner_ok authorizes example-bot-3 on example-bot-3", ok and "approval matched" in why, why)
ok, why = aw.check_access("example-bot-3", "example-org", "start", owner_ok="owner-set-token-9")
check("matching owner_ok authorizes an otherwise unmapped caller", ok and "approval matched" in why, why)
ok, why = aw.check_access("example-bot-3", "example-org", "start", owner_ok="not-the-token")
check("unmapped bot with a mismatched --owner-ok is refused", not ok and "no matching permission" in why, why)

# ---------------------------------------------------------------- inbox is per bot
os.makedirs(aw.p("inbox"), exist_ok=True)
open(aw.p("inbox", "example-bot.jsonl"), "w").write(json.dumps({"at": "t", "type": "wake", "summary": "EXAMPLE_BOT-ONLY"}) + "\n")
open(aw.p("inbox", "example-bot-2.jsonl"), "w").write(json.dumps({"at": "t", "type": "wake", "summary": "EXAMPLE_BOT_2-ONLY"}) + "\n")
code, out, _ = cli(aw.cmd_inbox, by="example-bot", ack=True)
check("inbox --by example-bot shows only example-bot and acks only that file",
      code == 0 and "EXAMPLE_BOT-ONLY" in out and "EXAMPLE_BOT_2-ONLY" not in out and not os.path.exists(aw.p("inbox", "example-bot.jsonl"))
      and os.path.exists(aw.p("inbox", "example-bot-2.jsonl")), out)

# ---------------------------------------------------------------- exempt uses the same admin check
code, out, msg = cli_msg(aw.cmd_exempt, action="add", bot="owner", by="example-bot-2")
check("exempt add by a non-admin is refused", code != 0 and "exact configured Owner approval" in (out + msg), out + msg)
code, out, msg = cli_msg(aw.cmd_allowlist, sub="add-lane", arg=None, name="nope", keyword=["k"], lane=None, note=None, by="example-bot-2")
check("allowlist edit by a non-admin is refused", code == 3 and "configured administrator" in out, out)

# ---------------------------------------------------------------- amp child env keeps only the read-only Neon URL
os.environ["GENERIC_DB_API_KEY"] = "nek"
os.environ["DATABASE_URL"] = "postgres://example-botad"
os.environ["PGPASSWORD"] = "pw"
os.environ["POSTGRES_URL"] = "postgres://also-example-botad"
os.environ["GENERIC_READONLY_URL"] = "postgres://generic-readonly@replica/db"
try:
    e = aw.amp_env("owner")
    check("amp_env drops GENERIC_DB_*/DATABASE_URL/PG*/POSTGRES* and keeps the readonly URL",
          "GENERIC_DB_API_KEY" not in e and "DATABASE_URL" not in e and "PGPASSWORD" not in e and "POSTGRES_URL" not in e
          and e.get("GENERIC_READONLY_URL", "").startswith("postgres://generic-readonly@replica/"))
    check("amp_env does not strip the parent environment", os.environ.get("GENERIC_DB_API_KEY") == "nek" and os.environ.get("PGPASSWORD") == "pw")
finally:
    for k in ("GENERIC_DB_API_KEY", "DATABASE_URL", "PGPASSWORD", "POSTGRES_URL", "GENERIC_READONLY_URL"):
        os.environ.pop(k, None)

# ---------------------------------------------------------------- version string and stop script
ens = os.path.join(os.path.dirname(os.path.abspath(__file__)), "amp_watch_ensure.sh")
def ver(v):
    r = subprocess.run(["bash", ens, "--check-version", v], capture_output=True, text=True, timeout=15)
    return r.returncode
check("version: semver accepted", ver("1.2.3") == 0 and ver("v1.2.3") == 0 and ver("1.2.3-rc.1") == 0)
check("version: path and metacharacters rejected", ver("../evil") != 0 and ver("1.2.3;curl") != 0 and ver("") != 0 and ver("latest") != 0)
start = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "amp_watch_start.sh")).read()
stop = start.split("  stop)", 1)[1].split("  restart)", 1)[0]
check("stop does not use a box-wide pkill -f", 'pkill -f "amp_watch.py run"' not in stop and 'pkill -f "amp top' not in stop
      and "$ROOT/scripts/amp_watch.py run" in stop, stop)

# ---------------------------------------------------------------- thread_workspace_shared visibility
orig_amp = REAL_AMP
try:
    aw.amp = lambda acct, args, **kw: (
        (0, "ok\n", "") if args[:2] == ["threads", "share"]
        else (0, json.dumps({"id": TID, "meta": {"visibility": "thread_workspace_shared"}}), "")
    )
    ok_vis, det_vis = aw.ensure_workspace_visibility("head", TID)
    check("ensure_workspace_visibility accepts thread_workspace_shared", ok_vis and det_vis == "thread_workspace_shared", (ok_vis, det_vis))
    aw.amp = lambda acct, args, **kw: (
        (0, "ok\n", "") if args[:2] == ["threads", "share"]
        else (0, json.dumps({"id": TID, "meta": {"visibility": "private"}}), "")
    )
    ok_priv, det_priv = aw.ensure_workspace_visibility("head", TID)
    check("ensure_workspace_visibility still rejects private", (not ok_priv) and "private" in det_priv, (ok_priv, det_priv))
finally:
    aw.amp = orig_amp

# ---------------------------------------------------------------- case-insensitive bot subscription & view lookups
orig_snap = aw.snapshot
try:
    TCASE = "T-00000000-0000-4000-8000-0000000000bb"
    aw.snapshot = lambda acct, tid, **kw: {"tid": tid, "title": "Case Test", "state": "working", "raw_state": "working",
                                            "msg_id": "M-1", "stype": None, "stop": None, "activity": aw.iso(),
                                            "nmsgs": 1, "text": "", "status_msg": "", "executor": "sandbox", "archived": False}
    cli(aw.cmd_subscribe, thread=TCASE, by="sample_bot", account="head", once=False, note=None, goal=None, stall_minutes=None, immediate=False)
    cli(aw.cmd_subscribe, thread=TCASE, by="Sample Bot", account="head", once=False, note=None, goal=None, stall_minutes=None, immediate=False)
    n_subs = aw.db().execute("SELECT COUNT(*) n FROM subs WHERE thread_id=?", (TCASE,)).fetchone()["n"]
    check("subscribe case variants do not create duplicate subs", n_subs == 1, n_subs)
    code, out, _ = cli(aw.cmd_list, by="SAMPLE-BOT", json=False)
    check("list --by SAMPLE-BOT finds sample subscription", code == 0 and TCASE in out, out)
    code, out, _ = cli(aw.cmd_resolve, thread=TCASE, by="Sample_Bot", as_="done", text="verified")
    check("resolve --by Sample_Bot matches sample subscription", code == 0 and "resolved" in out, out)
    code, out, _ = cli(aw.cmd_unsubscribe, thread=TCASE, by="SAMPLE BOT")
    check("unsubscribe --by SAMPLE BOT removes sample subscription", code == 0 and "unsubscribed" in out, out)
finally:
    aw.snapshot = orig_snap

# ---------------------------------------------------------------- status HEALTHY requires a live, fresh stream
q = 600
ok_stream = {"example-account": {"connected": True, "login": "ok", "last_line_age_s": 10}}
check("healthy: live stream is healthy", aw.watcher_healthy(True, 5, ok_stream, q))
check("healthy: stream DOWN is not healthy",
      not aw.watcher_healthy(True, 5, {"example-account": {"connected": False, "login": "ok", "last_line_age_s": 10}}, q))
check("healthy: stale last line is not healthy",
      not aw.watcher_healthy(True, 5, {"example-account": {"connected": True, "login": "ok", "last_line_age_s": 601}}, q))
check("healthy: missing last line is not healthy",
      not aw.watcher_healthy(True, 5, {"example-account": {"connected": True, "login": "ok", "last_line_age_s": None}}, q))
check("healthy: expired login is not healthy",
      not aw.watcher_healthy(True, 5, {"example-account": {"connected": True, "login": "EXPIRED", "last_line_age_s": 10}}, q))
check("healthy: stale heartbeat is not healthy", not aw.watcher_healthy(True, 91, ok_stream, q))

# ---------------------------------------------------------------- amp() timeout is wall-clock and kills the child
aw.amp = REAL_AMP
sleeper = os.path.join(TMP, "bin", "amp-sleep")
open(sleeper, "w").write("#!/bin/sh\nexec sleep 30\n")
os.chmod(sleeper, 0o755)
os.makedirs(os.path.join(os.environ["AMP_CRED_ROOT"], "head"), exist_ok=True)
old_bin = aw.AMP_BIN
aw.AMP_BIN = sleeper
t0 = time.time()
try:
    rc, out, err = aw.amp("head", ["threads", "list"], timeout=1)
finally:
    aw.AMP_BIN = old_bin
elapsed = time.time() - t0
check("amp() wall-clock timeout kills a stuck child", rc == 124 and err == "timeout" and elapsed < 8, (rc, err, elapsed))

# ---------------------------------------------------------------- host-pause gaps are not charged against lock wait
t0 = 1_000.0
check("pause adjust: no jump leaves t0 unchanged", aw._adjust_wait_start_for_pause(t0, t0, t0 + 5) == t0)
check("pause adjust: 1273s host pause is skipped",
      aw._adjust_wait_start_for_pause(t0, t0 + 10, t0 + 10 + 1273) == t0 + 1273)
check("pause adjust: after a pause, a further 5s of real wait is charged",
      aw._adjust_wait_start_for_pause(t0 + 1273, t0 + 10 + 1273, t0 + 10 + 1273 + 5) == t0 + 1273)

os.environ.pop("AW_REG_KEY", None)
print(f"\n{'ALL PASSED' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
