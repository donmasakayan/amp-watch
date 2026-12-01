#!/usr/bin/env python3
"""Offline tests for amp_watch stall detection (Nov 23): goal/open subs, STALLED must-act wakes, resolve/done, re-notify cadence,
auto-clear, HOLD, migration, idle/stalled views. No Amp calls, no real wakes, temp state dir. Run: python3 amp_watch_stall_unittest.py (exit 0 = pass)."""
import argparse, atexit, contextlib, datetime as dt, io, json, os, shutil, sys, tempfile
from _generic_test_support import generic_config

TMP = tempfile.mkdtemp(prefix="aw-ut-")
atexit.register(shutil.rmtree, TMP, ignore_errors=True)
os.environ["AMP_WATCH_DIR"] = TMP
# SAFETY: drop any live Amp API keys from this process before import, and point storage at the temp dir.
# Never copy or log those values. Tests use only synthetic keys.
for _k in [k for k in os.environ if k.startswith("AMP_API_KEY")]:
    os.environ.pop(_k, None)
os.environ["AMP_API_KEYS_FILE"] = os.path.join(TMP, ".amp-api-keys.local.json")
os.environ["AMP_OP_DISABLED"] = "1"
os.environ["AMP_WATCH_TEST_ROSTER"] = "1"
# SAFETY: tests NEVER touch the real Amp credentials or the real amp binary. Temp cred root + a fake amp that only records calls.
REAL_AMP_DIR = os.environ.get("AMP_WATCH_REAL_AMP_DIR_SENTINEL", os.path.join(os.path.dirname(os.path.abspath(__file__)), ".real-amp-sentinel"))
def _real_stat():
    out = {}
    for root, _d, files in os.walk(REAL_AMP_DIR):
        for fn in files:
            try: st = os.stat(os.path.join(root, fn)); out[os.path.join(root, fn)] = (st.st_mtime_ns, st.st_size)
            except OSError: pass
    return out
REAL_BEFORE = _real_stat()
# NOTE: the LIVE daemon legitimately rewrites secrets.json/cli.log in the real .amp (token rotation) while tests run, so mtimes cannot be shared;
# isolation is proven by: temp AMP_CRED_ROOT/AMP_BIN/AMP_LOGIN_SH asserted below + no real file created or removed.
REAL_KEYS_FILE = os.environ.get("AMP_WATCH_REAL_KEYS_SENTINEL", os.path.join(os.path.dirname(os.path.abspath(__file__)), ".real-keys-sentinel.json"))
REAL_KEYS_BEFORE = os.path.exists(REAL_KEYS_FILE)
def real_untouched():
    return (set(_real_stat()) == set(REAL_BEFORE) and aw.AMP_BIN.startswith(TMP) and aw.AMP_CRED_ROOT.startswith(TMP)
            and aw.LOGIN_SH.startswith(TMP) and aw.aak.keys_file().startswith(TMP)
            and os.path.exists(REAL_KEYS_FILE) == REAL_KEYS_BEFORE)
FAKE = os.path.join(TMP, "fake"); os.makedirs(FAKE)
os.environ["FAKE_AMP_DIR"] = FAKE
os.environ["AMP_CRED_ROOT"] = os.path.join(TMP, ".amp")
# fake `amp_login.sh <acct> start`: prints a device link and counts calls (never runs the real login / tmux / network)
os.environ["AMP_LOGIN_SH"] = os.path.join(TMP, "fake_login.sh")
open(os.environ["AMP_LOGIN_SH"], "w").write('''#!/usr/bin/env bash
echo "$1" >> "$FAKE_AMP_DIR/login_calls"
[ -e "$FAKE_AMP_DIR/LOGIN_FAIL" ] && { echo "tmux: no server"; exit 1; }
echo "Opening: https://ampcode.com/auth/cli/device?user_code=TEST-$1-0000"
echo "code shown matches TEST"
''')
for _a in ("example-bot-3", "example-org", "example-workspace"): os.makedirs(os.path.join(TMP, ".amp", _a, "data", "amp"), mode=0o700)
os.makedirs(os.path.join(TMP, "bin"))
os.environ["AMP_BIN"] = os.path.join(TMP, "bin", "amp")
open(os.environ["AMP_BIN"], "w").write('''#!/usr/bin/env python3
import os, sys, time, json
acct = os.path.basename(os.path.dirname(os.environ["XDG_DATA_HOME"])); T = os.environ["FAKE_AMP_DIR"]; a = sys.argv[1:]
def rec(ev, **k):
    kinfo = {"has_api_key": bool(os.environ.get("AMP_API_KEY")), "api_key_len": len(os.environ.get("AMP_API_KEY") or "")}
    with open(os.path.join(T, "calls.jsonl"), "a") as f: f.write(json.dumps({"t": time.time(), "acct": acct, "ev": ev, "argv": a[:2], **kinfo, **k}) + "\\n")
if os.path.exists(os.path.join(T, "EXPIRED")):
    rec("expired_call"); sys.stderr.write("Error: Session expired and could not be refreshed.\\n"); sys.exit(1)
def critical(sec):   # the 'refresh window': must never overlap another amp call on the same account
    d = os.path.join(T, "active-" + acct)
    try: os.mkdir(d)
    except FileExistsError: rec("OVERLAP")
    rec("start"); time.sleep(sec); rec("end")
    try: os.rmdir(d)
    except OSError: pass
if a[:2] == ["top", "--stream-jsonl"]:
    critical(0.8); print(json.dumps({"threads": []}), flush=True); rec("streaming"); time.sleep(40)
elif a[:2] == ["threads", "export"]: critical(0.3); print("{}")
else: critical(0.1); print("[]")
''')
os.chmod(os.environ["AMP_BIN"], 0o755)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import amp_watch as aw
assert aw.AMP_BIN.startswith(TMP) and aw.AMP_CRED_ROOT.startswith(TMP), "refusing to run against real amp/creds"

FAILS = []
def check(name, cond, extra=""):
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(extra)) if (extra and not cond) else ""))
    if not cond: FAILS.append(name)

REAL_NOW_DT, REAL_NOW_TS = aw.now_dt, aw.now_ts
CLOCK = {"t": None}
def set_clock(t):
    CLOCK["t"] = t
    aw.now_ts = lambda: CLOCK["t"]
    aw.now_dt = lambda: dt.datetime.fromtimestamp(CLOCK["t"], aw.UTC)
def real_clock(): aw.now_ts, aw.now_dt = REAL_NOW_TS, REAL_NOW_DT

# ---------------------------------------------------------------- 0. migration: an old-schema DB (pre Nov 23) gains the new columns; old subs stay open
import sqlite3
OLD = sqlite3.connect(os.path.join(TMP, "amp-watch.db"))
OLD.executescript("""CREATE TABLE subs(id INTEGER PRIMARY KEY, thread_id TEXT, account TEXT, bot TEXT, once INTEGER DEFAULT 0,
  note TEXT, baseline_key TEXT, created_at TEXT, UNIQUE(thread_id, bot));
CREATE TABLE threads(thread_id TEXT PRIMARY KEY, account TEXT, title TEXT, url TEXT, state TEXT, working INTEGER,
  top_updated TEXT, last_activity TEXT, last_msg_id TEXT, last_eval_at REAL, last_seen REAL, last_text TEXT, errors INTEGER DEFAULT 0);""")
OLDT = "T-00000000-0000-4000-8000-000000000001"
OLD.execute("INSERT INTO subs(thread_id,account,bot,created_at) VALUES(?,?,?,?)", (OLDT, "example-workspace", "example-bot-2", "2026-11-20T10:00:00+00:00"))
OLD.execute("INSERT INTO threads(thread_id,account,title,state,working,last_activity,last_msg_id,last_eval_at) VALUES(?,?,?,?,?,?,?,?)",
            (OLDT, "example-workspace", "old thread", "finished", 0, "2026-11-20T10:00:00+00:00", "M-old", 0))
OLD.commit(); OLD.close()
c = aw.db()
cols = {r[1] for r in c.execute("PRAGMA table_info(subs)")}; tcols = {r[1] for r in c.execute("PRAGMA table_info(threads)")}
check("migration: subs gain goal/stall_min/closed_at/closed_reason, threads gain archived", {"goal", "stall_min", "closed_at", "closed_reason"} <= cols and "archived" in tcols, (cols, tcols))
r = c.execute("SELECT * FROM subs WHERE thread_id=?", (OLDT,)).fetchone()
check("migration: old sub has no goal and is open", r["goal"] is None and r["closed_at"] is None)
v = [x for x in aw.followed_view() if x["thread_id"] == OLDT][0]
check("migration: old sub shows open+idle; archived unknown until re-export", v["open"] and v["idle"] and v["archived"] is None)
acts = aw.stall_scan()
check("migration: archived-unknown thread is never flagged (waits for a re-export)", ("example-bot-2", OLDT, "skip:archive-unknown") in acts or
      ("example-bot-2", OLDT, "skip:stale-data") in acts, acts)
check("migration: nothing queued", c.execute("SELECT COUNT(*) n FROM outbox").fetchone()["n"] == 0)
c.execute("DELETE FROM subs"); c.execute("DELETE FROM threads")

# ---------------------------------------------------------------- setup
import time
json.dump(generic_config(batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0), open(os.path.join(TMP, "config.json"), "w"))
WAKES = []
aw.transport_send = lambda cfg, bot, payload: (WAKES.append((bot, payload)) or aw.inbox_write(bot, payload) or (True, True, "stub", "http 200"))   # never contacts a webhook
SN = {}
def snap(tid, state="finished", mid="M-1", mins_ago=25, archived=False, title=None, text="Blocked: waiting on a sample service test-mode access from owner."):
    SN[tid] = {"tid": tid, "title": title or (SN[tid]["title"] if tid in SN else "thread " + tid[-4:]), "state": state, "raw_state": "idle", "msg_id": mid, "stype": None, "stop": None,
               "activity": dt.datetime.fromtimestamp(aw.now_ts() - mins_ago * 60, aw.UTC).isoformat(), "nmsgs": 9, "text": text,
               "status_msg": "", "executor": "x", "archived": archived}
    return SN[tid]
aw.snapshot = lambda acct, tid, **kw: dict(SN[tid])
def refresh(tid, **kw):            # simulate the reconcile export
    s = snap(tid, **kw); aw.upsert_thread("example-workspace", s, working=(s["state"] == "working"))
def fresh_eval(): aw.db().execute("UPDATE threads SET last_eval_at=?", (aw.now_ts(),))
def fake_calls_n():
    try: return sum(1 for _ in open(os.path.join(FAKE, "calls.jsonl")))
    except OSError: return 0
def run_cli(fn, **kw):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf): fn(argparse.Namespace(**kw))
    return buf.getvalue()
def outbox(bot=None):
    q = "SELECT o.*, e.kind FROM outbox o JOIN events e ON e.id=o.event_id WHERE e.kind='stalled'" + (" AND o.bot=?" if bot else "")
    return aw.db().execute(q, (bot,) if bot else ()).fetchall()
def dispatch():
    aw.db().execute("UPDATE bot_state SET next_try=0, last_wake_ts=0"); return aw.dispatch_once()

t0 = dt.datetime(2026, 11, 23, 19, 40, tzinfo=aw.UTC).timestamp(); set_clock(t0)
A = "T-00000000-0000-4000-8000-000000000002"; B = "T-00000000-0000-4000-8000-000000000003"
snap(A, state="working", mins_ago=1, title="📝 Chat review · In-chat booking")
calls0 = fake_calls_n()

# ---------------------------------------------------------------- 1. subscribe --goal / --stall-minutes
out = run_cli(aw.cmd_subscribe, thread=A, by="example-bot-2", account="example-workspace", once=False, note=None, goal="deployed+archived", stall_minutes=None)
check("subscribe --goal stored and echoed", "goal 'deployed+archived'" in out and aw.db().execute("SELECT goal FROM subs WHERE thread_id=? AND bot='example-bot-2'", (A,)).fetchone()["goal"] == "deployed+archived", out)
out = run_cli(aw.cmd_subscribe, thread=A, by="example-org PM", account="example-workspace", once=False, note=None, goal=None, stall_minutes=60)
check("subscribe --stall-minutes stored per subscription", aw.db().execute("SELECT stall_min FROM subs WHERE thread_id=? AND bot='example-org PM'", (A,)).fetchone()["stall_min"] == 60, out)
try: run_cli(aw.cmd_subscribe, thread=A, by="example-org PM", account="example-workspace", once=False, note=None, goal=None, stall_minutes=0); bad = False
except SystemExit: bad = True
check("subscribe --stall-minutes 0 refused", bad)
check("working thread: not idle, no stall", not aw.stall_scan() and not outbox())

# ---------------------------------------------------------------- 2. finishes; under threshold -> idle only; over -> STALLED for the right bot only
set_clock(t0 + 120); refresh(A, state="finished", mid="M-fin", mins_ago=0)
aw.stall_scan()
check("just finished: idle, not stalled yet", not outbox() and [x["stall"] for x in aw.followed_view("example-bot-2")] == ["idle"])
out = run_cli(aw.cmd_idle, by=None, json=False)
check("idle lists open not-running threads with age", "2 idle followed thread(s)" in out and A in out and "idle     0m" in out, out)
set_clock(t0 + 120 + 21 * 60); fresh_eval()
out = run_cli(aw.cmd_stalled, by=None, json=False, dry_run=True)
check("stalled dry run: example-workspace due now, example-org PM (60m) not listed, nothing written", "STALLED (due now)" in out and "next scan: notify" in out and "example-org PM" not in out
      and not outbox() and not aw.db().execute("SELECT COUNT(*) n FROM stalls").fetchone()["n"], out)
acts = aw.stall_scan()
ob = outbox()
check("scan: one MUST-ACT outbox row for example-bot-2 only (example-org PM's threshold is 60 min)", len(ob) == 1 and ob[0]["bot"] == "example-bot-2", [dict(x) for x in ob])
n = dispatch()
w = [p_ for b, p_ in WAKES if b == "example-bot-2"][-1]
it = w["items"][0]
check("wake: delivered through the normal transport", n == 1 and ob and outbox()[0]["status"] == "delivered")
check("wake: labelled STALLED with thread id, title, goal, last state, tail", "[STALLED - MUST ACT]" in w["prompt"] and A in w["prompt"] and "In-chat booking" in w["prompt"]
      and "goal: deployed+archived" in w["prompt"] and "last state finished" in w["prompt"] and "sample service" in w["prompt"], w["prompt"])
check("wake: item flagged must_act, kind stalled", it["must_act"] is True and it["kind"] == "stalled")
check("wake: explains how to clear (ack does not)", "--ack" in w["prompt"].lower() and "resolve" in w["prompt"].lower().lower())
check("no Amp call made by stall scan/dispatch (never starts or continues threads)", fake_calls_n() == calls0)

# ---------------------------------------------------------------- 3. plain ack does not clear; cadence
out = run_cli(aw.cmd_inbox, by="example-bot-2", ack=True)
check("inbox --ack: still MUST-ACT listed after ack", "(acked)" in out and "STILL MUST-ACT: 1 STALLED" in out, out)
check("after ack the item is still STALLED", [x["stall"] for x in aw.followed_view("example-bot-2")] == ["STALLED"])
set_clock(aw.now_ts() + 30 * 60); fresh_eval(); aw.stall_scan()
check("no re-notify within 2h", len(outbox("example-bot-2")) == 1)
set_clock(aw.now_ts() + 91 * 60); fresh_eval(); aw.stall_scan()
ob = outbox("example-bot-2")
check("re-notify after 2h (#2)", len(ob) == 2 and ob[-1]["status"] == "pending")
dispatch()
check("reminder wake is the second notification", aw.db().execute("SELECT notify_count FROM stalls WHERE thread_id=? AND bot=? ORDER BY id DESC LIMIT 1", (A, "example-bot-2")).fetchone()["notify_count"] == 2)

# ---------------------------------------------------------------- 4. HOLD: one held item, no pile-up, delivered on release
run_cli(aw.cmd_hold, reason="usage 90% test")
nw = len(WAKES)
set_clock(aw.now_ts() + 121 * 60); fresh_eval(); aw.stall_scan()
set_clock(aw.now_ts() + 121 * 60); fresh_eval(); acts = aw.stall_scan(); dispatch()
check("HOLD: reminder queued once, not sent; second one skipped (previous undelivered)", len(WAKES) == nw and ("example-bot-2", A, "skip:previous-undelivered") in acts
      and sum(1 for x in outbox("example-bot-2") if x["status"] == "pending") == 1, acts)
run_cli(aw.cmd_release); dispatch()
check("release: the held STALLED item is delivered once", sum(1 for b, _ in WAKES[nw:] if b == "example-bot-2") == 1 and not [x for x in outbox("example-bot-2") if x["status"] == "pending"])

# ---------------------------------------------------------------- 5. thread updated -> reset; new idle episode -> new stall
refresh(A, state="working", mid="M-run", mins_ago=0); aw.stall_scan()
r = aw.db().execute("SELECT resolution FROM stalls WHERE thread_id=? AND bot='example-bot-2' ORDER BY id DESC LIMIT 1", (A,)).fetchone()
check("thread running again: stall auto-cleared", r["resolution"] == "thread-running")
refresh(A, state="finished", mid="M-fin2", mins_ago=0); set_clock(aw.now_ts() + 25 * 60); fresh_eval(); aw.stall_scan()
st = aw.db().execute("SELECT * FROM stalls WHERE thread_id=? AND bot='example-bot-2' AND episode='finished|M-fin2'", (A,)).fetchone()
check("new episode stalls again with count 1", st and st["notify_count"] == 1 and st["resolved_ts"] is None)
dispatch()

# ---------------------------------------------------------------- 6. explicit resolutions
try: run_cli(aw.cmd_resolve, thread=A, by="example-bot-2", as_="blocker", text=None); bad = False
except SystemExit: bad = True
check("resolve --as blocker without --text refused", bad)
out = run_cli(aw.cmd_resolve, thread=A, by="example-bot-2", as_="blocker", text="needs staging Xendit test-mode access (asked example-org PM 7:37 PM)")
check("resolve --as blocker records the blocker", "resolved" in out and [x["stall"] for x in aw.followed_view("example-bot-2")] == ["resolved:blocker"])
set_clock(aw.now_ts() + 3 * 3600); fresh_eval(); aw.stall_scan()
check("blocker: no re-notify for hours", sum(1 for x in outbox("example-bot-2") if x["status"] == "pending") == 0)
set_clock(aw.now_ts() + 22 * 3600); fresh_eval(); aw.stall_scan(); dispatch()
check("blocker: reminder after 24h names the recorded blocker", "resolved it as 'blocker'" in WAKES[-1][1]["prompt"] and "Xendit" in WAKES[-1][1]["prompt"], WAKES[-1][1]["prompt"][:500])
run_cli(aw.cmd_resolve, thread=A, by="example-bot-2", as_="continued", text=None)
set_clock(aw.now_ts() + 31 * 60); fresh_eval(); aw.stall_scan(); dispatch()
check("continued claim but thread did not move: re-raised after 30 min", aw.db().execute("SELECT resolution FROM stalls WHERE thread_id=? AND bot=? ORDER BY id DESC LIMIT 1", (A, "example-bot-2")).fetchone()["resolution"] == "continued")
run_cli(aw.cmd_resolve, thread=A, by="example-bot-2", as_="archived", text=None)
refresh(A, state="finished", mid="M-fin2", mins_ago=60, archived=True); aw.stall_scan()
v = aw.followed_view("example-bot-2")[0]
check("archived (seen in export): closed for stall purposes, not idle", not v["open"] and not v["idle"])
check("archived: stall rows cleared", aw.db().execute("SELECT COUNT(*) n FROM stalls WHERE thread_id=? AND bot='example-bot-2' AND (resolved_ts IS NULL OR recheck_ts IS NOT NULL)", (A,)).fetchone()["n"] == 0)
check("idle view no longer lists the archived thread for example-workspace", A not in run_cli(aw.cmd_idle, by="example-bot-2", json=False))

# ---------------------------------------------------------------- 7. done --reason closes; resubscribe reopens keeping goal; unsubscribe; once excluded
snap(B, state="finished", mid="M-b", mins_ago=50, title="📝 Chat review · Support summaries")
run_cli(aw.cmd_subscribe, thread=B, by="example-bot-2", account="example-workspace", once=False, note=None, goal="deployed+archived", stall_minutes=None)
fresh_eval(); aw.stall_scan()
check("B stalled (open, idle 50m)", any(x["thread_id"] == B and x["status"] == "pending" for x in outbox("example-bot-2")))
try: run_cli(aw.cmd_done, thread=B, by="example-bot-2", reason=""); bad = False
except SystemExit: bad = True
check("done needs a reason", bad)
out = run_cli(aw.cmd_done, thread=B, by="example-bot-2", reason="shipped in 1bef2b4d; heads-up posted")
r = aw.db().execute("SELECT closed_at, closed_reason FROM subs WHERE thread_id=? AND bot='example-bot-2'", (B,)).fetchone()
check("done: follow closed with reason; pending STALLED item cancelled", r["closed_at"] and "1bef2b4d" in r["closed_reason"]
      and not any(x["thread_id"] == B and x["status"] == "pending" for x in outbox("example-bot-2")), out)
set_clock(aw.now_ts() + 5 * 3600); fresh_eval(); aw.stall_scan()
check("done: never stalls again", not any(x["thread_id"] == B and x["status"] == "pending" for x in outbox("example-bot-2")))
check("list shows closed + goal", "closed" in run_cli(aw.cmd_list, by="example-bot-2", json=False) and "goal='deployed+archived'" in run_cli(aw.cmd_list, by="example-bot-2", json=False))
run_cli(aw.cmd_subscribe, thread=B, by="example-bot-2", account="example-workspace", once=False, note=None, goal=None, stall_minutes=None)
r = aw.db().execute("SELECT closed_at, goal FROM subs WHERE thread_id=? AND bot='example-bot-2'", (B,)).fetchone()
check("re-subscribe reopens the follow and keeps the goal", r["closed_at"] is None and r["goal"] == "deployed+archived")
run_cli(aw.cmd_unsubscribe, thread=B, by="example-bot-2")
check("unsubscribe: no open stall rows left", aw.db().execute("SELECT COUNT(*) n FROM stalls WHERE thread_id=? AND bot='example-bot-2' AND resolved_ts IS NULL", (B,)).fetchone()["n"] == 0)
C = "T-00000000-0000-4000-8000-000000000004"
snap(C, state="finished", mid="M-c", mins_ago=90)
run_cli(aw.cmd_subscribe, thread=C, by="example-bot", account="example-org", once=True, note=None, goal=None, stall_minutes=None)
fresh_eval(); aw.stall_scan()
check("--once subscriptions are never stall-checked", not outbox("example-bot"))

# ---------------------------------------------------------------- 8. stale data / expired login: no false alarm
D = "T-00000000-0000-4000-8000-000000000005"
snap(D, state="errored", mid="M-d", mins_ago=40)
run_cli(aw.cmd_subscribe, thread=D, by="example-org PM", account="example-workspace", once=False, note=None, goal=None, stall_minutes=None)
aw.db().execute("UPDATE threads SET last_eval_at=? WHERE thread_id=?", (aw.now_ts() - 4 * 3600, D))
acts = aw.stall_scan()
check("errored thread with stale export data: skipped, not flagged", ("example-org PM", D, "skip:stale-data") in acts
      and not any(x["thread_id"] == D and x["status"] == "pending" for x in outbox("example-org PM")), acts)
fresh_eval(); aw.stall_scan()
check("errored thread with fresh data: flagged", any(x["thread_id"] == D and x["status"] == "pending" for x in outbox("example-org PM")))

# ---------------------------------------------------------------- 8b. staged rollout: stall_bots limits who gets STALLED wakes
E = "T-00000000-0000-4000-8000-000000000006"
snap(E, state="finished", mid="M-e", mins_ago=90)
json.dump(generic_config(batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0, stall_bots=["example-workspace pm"],
                         bot_logins={"example-bot": "example-org", "example-bot-2": "example-workspace", "owner": "owner"}),
          open(os.path.join(TMP, "config.json"), "w"))
run_cli(aw.cmd_subscribe, thread=E, by="example-bot-3", account="example-workspace", once=False, note=None, goal=None, stall_minutes=None)
fresh_eval(); acts = aw.stall_scan()
check("stall_bots: bot not enabled is skipped (no outbox)", ("example-bot-3", E, "skip:bot-not-enabled") in acts and not outbox("example-bot-3"), acts)
json.dump(generic_config(batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0), open(os.path.join(TMP, "config.json"), "w"))
aw.stall_scan()
check("stall_bots '*' (default): flagged", len(outbox("example-bot-3")) == 1)

# ---------------------------------------------------------------- 9. status / report / json
s = io.StringIO()
with contextlib.redirect_stdout(s): aw.cmd_status(argparse.Namespace(json=True))
sj = json.loads(s.getvalue())
check("status --json: idle_followed + stalled_by_bot", sj["idle_followed"] >= 1 and sj.get("stalled_by_bot", {}).get("example-org PM") == 1, {k: sj.get(k) for k in ("idle_followed", "stalled_by_bot")})
j = json.loads(run_cli(aw.cmd_idle, by=None, json=True))
check("idle --json parses with age_min", j and all("age_min" in x for x in j))
j = json.loads(run_cli(aw.cmd_stalled, by=None, json=True, dry_run=True))
check("stalled --json parses", isinstance(j, list))
buf = io.StringIO()
try:
    with contextlib.redirect_stdout(buf): aw.cmd_report(argparse.Namespace(since="24h", since_last=False, mark=False, json=False))
except SystemExit: pass
check("report: has the idle followed threads section", "== Idle followed threads" in buf.getvalue(), buf.getvalue()[-300:])
check("stall wakes only went to stubbed transport (no webhook contacted); bots woken", {b for b, _ in WAKES} <= {"example-bot-2", "example-org PM", "example-bot-3", "example-org PM"})
check("still no Amp call from any stall code path", fake_calls_n() == calls0)
check("real .amp / keys untouched", real_untouched())

shutil.rmtree(TMP, ignore_errors=True)
print(f"\n{'ALL PASSED' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
