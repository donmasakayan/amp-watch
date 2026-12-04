#!/usr/bin/env python3
"""Offline tests for amp_watch (no Amp calls, no wakes, temp state dir): log rotation + retention, report, export backoff/debounce,
stream-vanish coalescing, WAL checkpoint. Run: python3 amp_watch_unittest.py  (exit 0 = pass)."""
import argparse, atexit, contextlib, datetime as dt, io, json, os, shutil, sys, tempfile
from _generic_test_support import generic_config

TMP = tempfile.mkdtemp(prefix="aw-ut-")
atexit.register(shutil.rmtree, TMP, ignore_errors=True)
TEST_ACCOUNTS = ["example-org", "example-workspace", "example-bot-3"]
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
# Keep the fixture's configured account roster present for code paths that fold
# per-account side logs and for the worker-pool tests below.
json.dump(generic_config(accounts=TEST_ACCOUNTS, handoff_bot="Owner", batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0),
          open(os.path.join(TMP, "config.json"), "w"))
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

def reset_gate():
    aw.EXPORT_GATE.clear(); aw.PENDING_EVAL.clear(); aw.GONE.clear(); aw.STUCK_RETRY.clear()

def records(day=None):
    out = []
    d = os.path.join(TMP, "logs")
    for n in sorted(os.listdir(d)):
        if day and n != day + ".jsonl": continue
        out += [r for r in (json.loads(l) for l in open(os.path.join(d, n))) if "event" in r]
    return out

# ---------------------------------------------------------------- 1. rotation + retention + levels
base = dt.datetime(2026, 11, 20, 23, 59, 50, tzinfo=aw.UTC).timestamp()
set_clock(base); aw.log("t_a")
set_clock(base + 20); aw.log("t_b", level="warn"); aw.log("export_error", thread="x")
files = sorted(os.listdir(os.path.join(TMP, "logs")))
check("rotation: one file per UTC date", files == ["2026-11-20.jsonl", "2026-11-21.jsonl"], files)
check("rotation: events.jsonl still written", os.path.exists(os.path.join(TMP, "events.jsonl")) and sum(1 for _ in open(os.path.join(TMP, "events.jsonl"))) == 3)
recs = records()
check("every record has a level", all(r.get("level") in ("info", "warn", "error") for r in recs))
check("default levels mapped", [r["level"] for r in recs if r["event"] == "export_error"] == ["warn"])
aw.log("supervisor", ts_override="2026-11-20T10:00:00+00:00", msg="old line")
check("ts_override lands in its own date file", any(r["event"] == "supervisor" for r in records("2026-11-20")))
check("secrets scrubbed", "[redacted]" in aw.scrub("Authorization: " + "Bearer" + " abcdef0123456789abcdef") and "abcdef0123456789abcdef" not in aw.scrub("token=" + "abcdef0123456789abcdef"))
for i in (29, 30, 31, 45):   # retention: 30 days
    d = (dt.date(2026, 11, 21) - dt.timedelta(days=i)).isoformat()
    open(os.path.join(TMP, "logs", d + ".jsonl"), "w").write("{}\n")
set_clock(dt.datetime(2026, 11, 21, 12, 0, tzinfo=aw.UTC).timestamp())
gone = aw.prune_logs(30)
left = sorted(os.listdir(os.path.join(TMP, "logs")))
check("retention: >30 day old files removed, 29/30 kept", len(gone) == 2 and (dt.date(2026, 11, 21) - dt.timedelta(days=30)).isoformat() + ".jsonl" in left
      and (dt.date(2026, 11, 21) - dt.timedelta(days=31)).isoformat() + ".jsonl" not in left, (gone, left))
check("log dir mode 700", oct(os.stat(os.path.join(TMP, "logs")).st_mode & 0o777) == "0o700")

# ---------------------------------------------------------------- 2. export gate: debounce + rate-limit backoff
CALLS = []
SNAP = {"mode": "rl"}
def fake_snapshot(acct, tid, **kw):
    CALLS.append((tid, aw.now_ts()))
    if SNAP["mode"] == "rl": return {"error": "Error: Failed to export thread: Too many full reads of this thread. Try again in a minute."}
    if SNAP["mode"] == "err": return {"error": "bad json from export"}
    st = SNAP["mode"]
    return {"tid": tid, "title": "t", "state": st, "raw_state": "idle", "msg_id": "M-" + SNAP.get("mid", "1"), "stype": None, "stop": None,
            "activity": dt.datetime.fromtimestamp(aw.now_ts() - 5, aw.UTC).isoformat(), "nmsgs": 3, "text": "done", "status_msg": "", "executor": "x"}
aw.snapshot = fake_snapshot
T = "T-00000000-0000-4000-8000-000000000001"
t0 = dt.datetime(2026, 11, 21, 13, 0, tzinfo=aw.UTC).timestamp(); set_clock(t0)
reset_gate(); SNAP["mode"] = "rl"
for _ in range(25): aw.evaluate("example-org", T, "stream", stream_says_done=True)
check("hammer: 25 triggers in a burst -> 1 export", len(CALLS) == 1, len(CALLS))
g = aw.EXPORT_GATE[T]
check("rate-limit: first backoff >= 60 s", g["next_ok"] - t0 >= 60 and g["kind"] == "rl", g)
set_clock(t0 + 30); aw.evaluate("example-org", T, "stream"); check("still gated at +30 s", len(CALLS) == 1)
set_clock(t0 + 61); aw.process_pending()
check("pending trigger retried once the gate opens (not lost)", len(CALLS) == 2, len(CALLS))
check("rate-limit: backoff doubles (>=120 s)", aw.EXPORT_GATE[T]["next_ok"] - (t0 + 61) >= 120, aw.EXPORT_GATE[T])
set_clock(t0 + 61 + 100); aw.process_pending(); check("no export during doubled backoff", len(CALLS) == 2)
set_clock(t0 + 61 + 121); aw.process_pending(); check("export after doubled backoff", len(CALLS) == 3)
check("backoff capped at export_rl_backoff_max_s", min(aw.load_cfg()["export_rl_backoff_max_s"], 60 * 2 ** 20) == 900)
# recovery: real finish event not lost, gate reset
n_before = len(CALLS); SNAP["mode"] = "finished"
set_clock(t0 + 61 + 121 + 400); aw.process_pending()
ev = aw.db().execute("SELECT COUNT(*) n FROM events WHERE thread_id=?", (T,)).fetchone()["n"]
check("finish event emitted after backoff clears", ev == 1 and len(CALLS) == n_before + 1, (ev, len(CALLS), n_before))
check("gate reset after success", aw.EXPORT_GATE[T]["fails"] == 0 and aw.EXPORT_GATE[T]["kind"] is None)
rl_logs = [r for r in records() if r["event"] == "export_error" and r.get("rate_limited")]
check("export_error logs backoff_s + consecutive", rl_logs and all("backoff_s" in r and "consecutive" in r for r in rl_logs) and rl_logs[-1]["backoff_s"] >= 120, rl_logs[-1:] )
# non rate-limit error: shorter backoff
reset_gate(); CALLS.clear(); SNAP["mode"] = "err"; set_clock(t0 + 5000)
aw.evaluate("example-org", T, "reconcile"); aw.evaluate("example-org", T, "reconcile")
check("other export errors back off too (30 s)", len(CALLS) == 1 and 29 <= aw.EXPORT_GATE[T]["next_ok"] - (t0 + 5000) <= 31)
# debounce on success
reset_gate(); CALLS.clear(); SNAP["mode"] = "working"; set_clock(t0 + 9000)
for _ in range(10): aw.evaluate("example-org", T, "stream")
check("debounce: 10 rapid triggers -> 1 export", len(CALLS) == 1, len(CALLS))
set_clock(t0 + 9000 + 11); aw.process_pending(); check("coalesced trigger runs after the 10 s gap", len(CALLS) == 2)

# ---------------------------------------------------------------- 3. stream vanish: once per absence, finish not lost
reset_gate(); CALLS.clear()
T2 = "T-00000000-0000-4000-8000-000000000002"
set_clock(t0 + 20000)
aw.db().execute("INSERT INTO subs(thread_id,account,bot,created_at) VALUES(?,?,?,?)", (T2, "example-org", "Owner", aw.iso()))
aw.db().execute("INSERT INTO threads(thread_id,account,title,state,working) VALUES(?,?,?,?,1)", (T2, "example-org", "t", "working"))
SNAP["mode"] = "working"
for i in range(40): aw.handle_stream("example-org", [{"id": "T-00000000-0000-4000-8000-000000000099", "working": True, "updatedAt": str(i)}])   # T2 absent on every line
check("vanish x40 stream lines -> 1 export", len(CALLS) == 1, len(CALLS))
check("vanish logged once", sum(1 for r in records() if r["event"] == "stream_disappeared" and r.get("thread") == T2) == 1)
check("stream-retry scheduled with backoff, not every line", T2 in aw.STUCK_RETRY and aw.STUCK_RETRY[T2][0] - aw.now_ts() >= 10)
SNAP["mode"] = "finished"; SNAP["mid"] = "2"
set_clock(t0 + 20000 + 11)
due = aw.STUCK_RETRY[T2][0] <= aw.now_ts()
check("retry due within 10 s", due)
aw.evaluate("example-org", T2, "stream-retry", stream_says_done=True)
row = aw.db().execute("SELECT working, state FROM threads WHERE thread_id=?", (T2,)).fetchone()
check("finish detected after vanish, event emitted, working flag cleared", aw.db().execute("SELECT COUNT(*) n FROM events WHERE thread_id=?", (T2,)).fetchone()["n"] == 1 and row["working"] == 0, dict(row))
n = len(CALLS)
set_clock(t0 + 20000 + 400)
for i in range(40): aw.handle_stream("example-org", [{"id": "T-00000000-0000-4000-8000-000000000099", "working": True, "updatedAt": "z%d" % i}])
check("after finish, absent thread no longer triggers exports", len(CALLS) == n, (len(CALLS), n))

# ---------------------------------------------------------------- 4. WAL checkpoint
c = aw.db(); c.execute("CREATE TABLE IF NOT EXISTS junk(x TEXT)")
for i in range(2000): c.execute("INSERT INTO junk VALUES(?)", ("x" * 2000,))
wal_before = aw._fsize(os.path.join(TMP, "amp-watch.db-wal"))
after = aw.wal_checkpoint("test")
check("WAL grew then truncated by checkpoint", wal_before > 1_000_000 and after is not None and after <= 4096, (wal_before, after))
check("wal_checkpoint logged", any(r["event"] == "wal_checkpoint" and r.get("reason") == "test" for r in records()))
aw.health_snapshot("test")
h = [r for r in records() if r["event"] == "health"][-1]
check("health snapshot has rss/fds/db/wal/subs/queue", all(k in h for k in ("rss_mb", "fds", "db_kb", "wal_kb", "subs", "open_threads", "undelivered", "counters", "streams")) and h["rss_mb"] and h["fds"], h)

# side-log folding
open(os.path.join(TMP, "supervisor.log"), "w").write("2026-11-21T20:00:00+00:00 daemon exited rc=1; restart in 5s\n2026-11-21T20:00:05+00:00 daemon started pid 1\n")
open(os.path.join(TMP, "stream-example-workspace.err"), "w").write("some warning Bearer abcdefabcdefabcdef\n")
aw.ingest_side_logs()
sv = [r for r in records("2026-11-21") if r["event"] == "supervisor"]
check("supervisor.log folded with levels and original ts", len(sv) == 2 and sv[0]["level"] == "warn" and sv[1]["level"] == "info" and sv[0]["ts"].startswith("2026-11-21T20:00:00"), sv)
se = [r for r in records() if r["event"] == "stream_stderr"]
check("stream stderr folded and scrubbed", se and "abcdefabcdefabcdef" not in se[-1]["text"])
aw.ingest_side_logs(); check("ingest is idempotent (offsets)", len([r for r in records() if r["event"] == "supervisor" and r.get("msg", "").startswith("daemon exited rc=1")]) == 1)

# ---------------------------------------------------------------- 4b. export worker pool
import threading, time
real_clock(); reset_gate()
json.dump(generic_config(accounts=TEST_ACCOUNTS, handoff_bot="Owner", batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0,
                         export_min_gap_s=1, export_workers=2, export_queue_max=32),
          open(os.path.join(TMP, "config.json"), "w"))
BEH = {}; PCALLS = {}; PLOCK = threading.Lock()
def pool_snapshot(acct, tid, **kw):   # kw: timeout/lock (giant lane, Nov 24)
    with PLOCK: PCALLS[tid] = PCALLS.get(tid, 0) + 1
    b = BEH.get(tid)
    if b: return b()
    return {"tid": tid, "title": "t", "state": "finished", "raw_state": "idle", "msg_id": "M-" + tid[-4:], "stype": None, "stop": None,
            "activity": dt.datetime.now(aw.UTC).isoformat(), "nmsgs": 3, "text": "done", "status_msg": "", "executor": "x"}
aw.snapshot = pool_snapshot
WAKES = []
aw.transport_send = lambda cfg, bot, payload: (WAKES.append((bot, payload.get("wake_id"))) or (True, True, "stub", "http 200"))   # never contacts a webhook
def sub(tid, acct="example-org", bot="Owner", working=False):
    aw.db().execute("INSERT OR REPLACE INTO subs(thread_id,account,bot,created_at) VALUES(?,?,?,?)", (tid, acct, bot, aw.iso()))
    if working: aw.db().execute("INSERT OR REPLACE INTO threads(thread_id,account,title,state,working,last_activity) VALUES(?,?,?,?,1,?)",
                                (tid, acct, "t", "working", "2026-11-20T00:00:00+00:00"))
BIG, FIN, SLOW = "T-00000000-0000-4000-8000-000000000003", "T-00000000-0000-4000-8000-000000000004", "T-00000000-0000-4000-8000-000000000005"
RELEASE = threading.Event()
def slow():
    RELEASE.wait(60)
    return {"tid": BIG, "title": "huge", "state": "working", "raw_state": "working", "msg_id": "M-big", "stype": None, "stop": None,
            "activity": aw.iso(), "nmsgs": 13000, "text": "", "status_msg": "", "executor": "x"}
BEH[BIG] = slow
sub(BIG, working=True); sub(FIN)
stop1 = threading.Event(); aw.start_export_pool(stop1)
t = time.time(); jb = aw.evaluate("example-org", BIG, "stream"); dt_submit = time.time() - t
check("pool: submitting a slow export returns immediately (stream thread not blocked)", dt_submit < 0.3, dt_submit)
time.sleep(0.3)
t = time.time(); jf = aw.evaluate("example-org", FIN, "stream", stream_says_done=True); r = jf.wait(5)
check("slow export of one thread does not block another thread's finish", r == "ok" and (time.time() - t) < 2 and BIG in aw.INFLIGHT, (r, time.time() - t))
check("finish event emitted while the huge export is still running", aw.db().execute("SELECT COUNT(*) n FROM events WHERE thread_id=?", (FIN,)).fetchone()["n"] == 1)
sent1 = aw.dispatch_once(); sent2 = aw.dispatch_once()
check("wake path unchanged: exactly one wake for the finish, none on repeat", sent1 == 1 and sent2 == 0 and len(WAKES) == 1 and WAKES[0][0] == "Owner", (sent1, sent2, WAKES))
check("outbox delivered once", aw.db().execute("SELECT COUNT(*) n FROM outbox WHERE thread_id=? AND status='delivered'", (FIN,)).fetchone()["n"] == 1)
jf2 = aw.evaluate("example-org", FIN, "reconcile"); time.sleep(1.2); jf3 = aw.evaluate("example-org", FIN, "reconcile"); jf3.wait(5)
check("re-export of an already-finished thread dedupes (no second event/wake)", aw.db().execute("SELECT COUNT(*) n FROM events WHERE thread_id=?", (FIN,)).fetchone()["n"] == 1 and aw.dispatch_once() == 0)

# heartbeat: the tick runs the stuck sweep for a *different* slow thread; with inline exports this would wedge the tick
BEH[SLOW] = slow; sub(SLOW, working=True)
aw.TICK_S = 0.2
hb_path = os.path.join(TMP, "heartbeat")
stop_tick = threading.Event(); tk = threading.Thread(target=aw.tick_loop, args=(stop_tick,), daemon=True); tk.start()
time.sleep(1.5)
check("tick submitted the slow thread's sweep to the pool (in flight)", SLOW in aw.INFLIGHT and PCALLS.get(SLOW) == 1, (list(aw.INFLIGHT), PCALLS.get(SLOW)))
hb1 = int(open(hb_path).read()); time.sleep(2.2); hb2 = int(open(hb_path).read())
check("heartbeat keeps advancing during a 50 s-style export", hb2 > hb1, (hb1, hb2))
# single-flight
for _ in range(6): aw.evaluate("example-org", BIG, "stream", stream_says_done=True)
check("single-flight: 6 triggers while BIG is in flight -> still 1 snapshot call", PCALLS[BIG] == 1, PCALLS[BIG])
check("single-flight: triggers coalesced into one pending check", BIG in aw.PENDING_EVAL)
BEH[BIG] = lambda: {"tid": BIG, "title": "huge", "state": "finished", "raw_state": "idle", "msg_id": "M-bigdone", "stype": None, "stop": None,
                    "activity": aw.iso(), "nmsgs": 13001, "text": "ok", "status_msg": "", "executor": "x"}
RELEASE.set(); jb.wait(10)
time.sleep(3.5)   # tick runs process_pending once the 1 s gate opens
check("single-flight: exactly one follow-up export after release (2 total)", PCALLS[BIG] == 2, PCALLS[BIG])
check("finish of the huge thread is not lost (event emitted via the pool)", aw.db().execute("SELECT COUNT(*) n FROM events WHERE thread_id=? AND kind='finished'", (BIG,)).fetchone()["n"] == 1)
stop_tick.set(); tk.join(5); aw.TICK_S = 5

# backoff through the pool
RL = "T-00000000-0000-4000-8000-000000000006"; sub(RL)
BEH[RL] = lambda: {"error": "Error: Failed to export thread: Too many full reads of this thread. Try again in a minute."}
j = aw.evaluate("example-org", RL, "stream"); r = j.wait(5)
for _ in range(10): aw.evaluate("example-org", RL, "stream")
check("backoff via pool: rate-limited result, one call, >=60 s gate", r == "rate_limited" and PCALLS[RL] == 1 and aw.EXPORT_GATE[RL]["next_ok"] - time.time() >= 59, (r, PCALLS[RL]))
aw.process_pending(); time.sleep(0.5)
check("backoff via pool: pending retry not run during backoff", PCALLS[RL] == 1)

# many finishes at once: SQLite thread-safety under concurrent workers
N = 24; ids = [f"T-00000000-0000-4000-8000-0000000000{10 + i:02d}" for i in range(N)]
for i in ids: sub(i)
js = [aw.evaluate("example-org" if k % 2 else "example-workspace", i, "stream", stream_says_done=True) for k, i in enumerate(ids)]
rs = [j.wait(20) for j in js]
nev = aw.db().execute("SELECT COUNT(*) n FROM events WHERE thread_id>=? AND thread_id<=?", (ids[0], ids[-1])).fetchone()["n"]
nob = aw.db().execute("SELECT COUNT(*) n FROM outbox WHERE thread_id>=? AND thread_id<=?", (ids[0], ids[-1])).fetchone()["n"]
check("concurrent workers: 24 finishes -> 24 events, 24 outbox rows, no errors", rs.count("ok") == N and nev == N and nob == N, (rs.count("ok"), nev, nob))
stop1.set(); time.sleep(1.2)

# bounded queue
json.dump(generic_config(accounts=TEST_ACCOUNTS, handoff_bot="Owner", batch_window_s=0, export_min_gap_s=1, export_workers=1, export_queue_max=1),
          open(os.path.join(TMP, "config.json"), "w"))
RELEASE2 = threading.Event(); aw.POOL = None; reset_gate()
Q = [f"T-00000000-0000-4000-8000-0000000000{40 + i:02d}" for i in range(3)]
for q in Q:
    BEH[q] = (lambda q=q: (RELEASE2.wait(30), {"tid": q, "title": "t", "state": "finished", "raw_state": "idle", "msg_id": "M-" + q[-2:], "stype": None, "stop": None,
                                               "activity": aw.iso(), "nmsgs": 1, "text": "", "status_msg": "", "executor": "x"})[1])
    sub(q, acct="example-workspace")
stop2 = threading.Event(); aw.start_export_pool(stop2)
j0 = aw.evaluate("example-workspace", Q[0], "stream"); time.sleep(0.3); j1 = aw.evaluate("example-workspace", Q[1], "stream"); j2 = aw.evaluate("example-workspace", Q[2], "stream")
check("bounded queue: overflow is coalesced for retry, not blocked or dropped", j2.res == "queue_full" and Q[2] in aw.PENDING_EVAL and Q[2] not in aw.INFLIGHT, (j2.res, list(aw.PENDING_EVAL)))
RELEASE2.set(); j0.wait(10); j1.wait(10); time.sleep(1.2); aw.process_pending(); time.sleep(1.5)
check("bounded queue: overflowed thread processed after the queue drains", aw.db().execute("SELECT COUNT(*) n FROM events WHERE thread_id=?", (Q[2],)).fetchone()["n"] == 1)
stop2.set(); aw.POOL = None; time.sleep(1.2)
json.dump(generic_config(accounts=TEST_ACCOUNTS, handoff_bot="Owner", batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0),
          open(os.path.join(TMP, "config.json"), "w"))

# ---------------------------------------------------------------- 4c. per-account Amp lock (fake amp, temp cred root)
real_clock()
def fake_calls():
    try: return [json.loads(l) for l in open(os.path.join(FAKE, "calls.jsonl"))]
    except OSError: return []
def fake_reset():
    for n in os.listdir(FAKE):
        p_ = os.path.join(FAKE, n)
        shutil.rmtree(p_) if os.path.isdir(p_) else os.remove(p_)
import threading, time
def hammer(acct, n):
    ths = [threading.Thread(target=lambda: aw.amp(acct, ["threads", "export", "T-00000000-0000-4000-8000-000000000098"], timeout=30)) for _ in range(n)]
    for t in ths: t.start()
    for t in ths: t.join()
# control: WITHOUT the lock the same load overlaps (proves the test can detect the bug)
fake_reset(); real_lock = aw.acct_lock
class NoLock:
    def __init__(self, *a, **k): pass
    def __enter__(self): return self
    def __exit__(self, *a): pass
aw.acct_lock = NoLock; hammer("example-org", 6); aw.acct_lock = real_lock
check("control: without the lock, concurrent callers on one account overlap", sum(1 for c in fake_calls() if c["ev"] == "OVERLAP") > 0)
fake_reset(); t0 = time.time()
th = [threading.Thread(target=hammer, args=(a, n)) for a, n in (("example-org", 6), ("example-workspace", 4), ("example-bot-3", 3))]
for t in th: t.start()
for t in th: t.join()
cs = fake_calls()
check("lock: 13 concurrent amp calls over 3 accounts -> zero overlap within an account", sum(1 for c in cs if c["ev"] == "OVERLAP") == 0 and sum(1 for c in cs if c["ev"] == "start") == 13,
      (sum(1 for c in cs if c["ev"] == "OVERLAP"), sum(1 for c in cs if c["ev"] == "start")))
nx = sorted((c for c in cs if c["acct"] == "example-org" and c["ev"] in ("start", "end")), key=lambda c: c["t"])
check("lock: per-account calls strictly alternate start/end (serialized)", [c["ev"] for c in nx] == ["start", "end"] * 6, [c["ev"] for c in nx])
check("lock file created inside the account dir, mode 600", oct(os.stat(os.path.join(TMP, ".amp", "example-org", ".amp.lock")).st_mode & 0o777) == "0o600")
# stream start holds the lock through its auth/refresh window, then releases it so exports can run while it streams
fake_reset(); res = {}
def start_stream():
    res["proc"] = aw.spawn_locked("example-workspace", [aw.AMP_BIN, "top", "--stream-jsonl"], op="stream-start",
                                  ready=lambda pr: bool(__import__("select").select([pr.stdout.fileno()], [], [], 0)[0]),
                                  stdout=__import__("subprocess").PIPE, stderr=__import__("subprocess").DEVNULL, start_new_session=True)
ts = threading.Thread(target=start_stream); ts.start(); time.sleep(0.25)
t1 = time.time(); aw.amp("example-workspace", ["threads", "export", "T-00000000-0000-4000-8000-000000000097"], timeout=30); t_exp = time.time() - t1
ts.join(); proc = res["proc"]; cs = fake_calls()
st_end = [c["t"] for c in cs if c["argv"] == ["top", "--stream-jsonl"] and c["ev"] == "end"][0]
ex_start = [c["t"] for c in cs if c["argv"] == ["threads", "export"] and c["ev"] == "start"][0]
check("stream start: another amp call on the account waits for the stream's auth window", ex_start >= st_end and not any(c["ev"] == "OVERLAP" for c in cs), (ex_start - st_end))
check("stream start: lock released once streaming; export completed while the stream is still alive", proc.poll() is None and t_exp < 5)
try: os.killpg(proc.pid, 9)
except OSError: pass
proc.wait()
# login-expired circuit breaker: dead login -> amp not invoked (only a rate-limited probe)
fake_reset(); open(os.path.join(FAKE, "EXPIRED"), "w").close()
aw.mark_login("example-bot-3", False, "test")
r1 = aw.amp("example-bot-3", ["threads", "export", "T-00000000-0000-4000-8000-000000000096"]); r2 = aw.amp("example-bot-3", ["threads", "export", "T-00000000-0000-4000-8000-000000000096"]); r3 = aw.amp("example-bot-3", ["threads", "export", "T-00000000-0000-4000-8000-000000000096"])
cs = fake_calls()
check("expired login: amp is not hammered (<=1 probe in a burst, no export invoked)", r1[0] == 1 and r3[0] == 1 and len(cs) == 1 and cs[0]["argv"] == ["threads", "list"], cs)
os.remove(os.path.join(FAKE, "EXPIRED")); aw.kv_set("probe:example-bot-3", 0)
r4 = aw.amp("example-bot-3", ["threads", "export", "T-00000000-0000-4000-8000-000000000096"])
check("after re-login the probe clears the flag and calls go through", r4[0] == 0 and not aw.login_flagged("example-bot-3"), r4)
check("export_workers defaults to 1 per account", aw.load_cfg()["export_workers"] == 1)
check("tests never touched the real .amp dir or real amp", real_untouched())

# amp_lock policy: API-key calls may overlap in auto mode; device-login and
# explicit always mode remain serialized. These checks run after the hammer /
# fake_calls overlap controls above and use only synthetic credentials.
LOCK_CFG_PATH = os.path.join(TMP, "config.json")
LOCK_CFG_BASE = json.load(open(LOCK_CFG_PATH))
def write_lock_cfg(mode):
    cfg = json.load(open(LOCK_CFG_PATH))
    cfg["amp_lock"] = mode
    json.dump(cfg, open(LOCK_CFG_PATH, "w"))

fake_reset(); aw.AMP_LOCK_MODE_SEEN.clear(); write_lock_cfg("auto")
os.environ["AMP_API_KEY_EXAMPLE_ORG"] = "fake"
hammer("example-org", 6)
check("amp_lock auto API-key: concurrent calls overlap", sum(1 for c in fake_calls() if c["ev"] == "OVERLAP") > 0)

fake_reset(); aw.AMP_LOCK_MODE_SEEN.clear(); os.environ.pop("AMP_API_KEY_EXAMPLE_ORG", None)
hammer("example-org", 6)
check("amp_lock auto device-login: calls are serialized", sum(1 for c in fake_calls() if c["ev"] == "OVERLAP") == 0)

fake_reset(); aw.AMP_LOCK_MODE_SEEN.clear(); os.environ["AMP_API_KEY_EXAMPLE_ORG"] = "fake"
aw.db().execute("DELETE FROM kv WHERE k=?", ("amp_lock_mode:example-org",))
before_modes = len([r for r in records() if r["event"] == "amp_lock_mode" and r.get("account") == "example-org"])
aw.amp_lock_needed("example-org"); aw.amp_lock_needed("example-org")
after_modes = len([r for r in records() if r["event"] == "amp_lock_mode" and r.get("account") == "example-org"])
check("amp_lock mode is persisted once per account with the right decision",
      after_modes - before_modes == 1 and aw.kv_get("amp_lock_mode:example-org") == "concurrent",
      (before_modes, after_modes, aw.kv_get("amp_lock_mode:example-org")))

# A fresh process seeds its in-memory decision from the durable mode, so an
# unchanged API-key decision does not emit a duplicate mode event.
aw.AMP_LOCK_MODE_SEEN.clear()
before_modes = len([r for r in records() if r["event"] == "amp_lock_mode" and r.get("account") == "example-org"])
aw.amp_lock_needed("example-org")
after_modes = len([r for r in records() if r["event"] == "amp_lock_mode" and r.get("account") == "example-org"])
check("amp_lock cache seeds from persisted mode after restart",
      after_modes == before_modes and aw.AMP_LOCK_MODE_SEEN.get("example-org") is False,
      (before_modes, after_modes, aw.AMP_LOCK_MODE_SEEN.get("example-org")))

fake_reset(); aw.AMP_LOCK_MODE_SEEN.clear(); write_lock_cfg("always")
before_modes = len([r for r in records() if r["event"] == "amp_lock_mode" and r.get("account") == "example-org"])
hammer("example-org", 6)
after_modes = len([r for r in records() if r["event"] == "amp_lock_mode" and r.get("account") == "example-org"])
check("amp_lock always API-key: calls are serialized", sum(1 for c in fake_calls() if c["ev"] == "OVERLAP") == 0)
check("amp_lock mode logs when the persisted decision changes",
      after_modes == before_modes + 1 and aw.kv_get("amp_lock_mode:example-org") == "locked",
      (before_modes, after_modes, aw.kv_get("amp_lock_mode:example-org")))
os.environ.pop("AMP_API_KEY_EXAMPLE_ORG", None); json.dump(LOCK_CFG_BASE, open(LOCK_CFG_PATH, "w")); aw.AMP_LOCK_MODE_SEEN.clear()

# ---------------------------------------------------------------- 5. report

# ---------------------------------------------------------------- 4b. HOLD mode + login-expired alerts + ensure.sh
real_clock()
import subprocess
WAKEP = []
aw.transport_send = lambda cfg, bot, payload: (WAKES.append((bot, payload.get("wake_id"))) or WAKEP.append((bot, payload)) or (True, True, "stub", "http 200"))
def fake_login_calls():
    try: return [l.strip() for l in open(os.path.join(FAKE, "login_calls"))]
    except OSError: return []
def mk_event(tid, bot, n=1):
    sub(tid, bot=bot)
    aw.emit_event("finished", {"tid": tid, "msg_id": f"M-{tid[-4:]}{n}", "nmsgs": 3, "title": "title " + tid[-4:], "stop": None, "raw_state": "idle",
                               "text": "all done", "activity": aw.iso()}, "example-org", "test")
    aw.db().execute("UPDATE outbox SET created_ts=? WHERE thread_id=? AND bot=?", (time.time() - 100, tid, bot))
def status_json():
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf): aw.cmd_status(argparse.Namespace(json=True))
    return json.loads(buf.getvalue())
def status_text():
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf): aw.cmd_status(argparse.Namespace(json=False))
    return buf.getvalue()
def run_cli(fn, **kw):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf): fn(argparse.Namespace(**kw))
    return buf.getvalue()
def log_events(name):
    out = []
    for fn in os.listdir(aw.LOGS_DIR()):
        for l in open(os.path.join(aw.LOGS_DIR(), fn)):
            d = json.loads(l)
            if d.get("event") == name: out.append(d)
    return out
TH = lambda i: f"T-00000000-0000-4000-8000-0000000000{90 + i:02d}"
aw.db().execute("UPDATE outbox SET status='delivered' WHERE status IN ('pending','sending')")   # leftovers from the stress tests above
base_health = status_json()["healthy"]
n0 = len(WAKES)
out = run_cli(aw.cmd_hold, reason="Generic usage 95% test")
h = aw.hold_info()
check("hold: HOLD file has reason + UTC timestamp, 'hold' event logged", h and h["reason"] == "Generic usage 95% test" and h["since"].endswith("+00:00") and len(log_events("hold")) == 1 and "HOLD ON" in out, (h, out))
for i, bot in ((1, "HoldBot1"), (2, "HoldBot1"), (3, "HoldBot1"), (4, "HoldBot2")): mk_event(TH(i), bot)
check("hold: events are still recorded and fanned out to the outbox", aw.db().execute("SELECT COUNT(*) n FROM events WHERE thread_id LIKE 'T-00000000-0000-4000-8000-00000000009%'").fetchone()["n"] == 4
      and aw.held_counts() == {"HoldBot1": 3, "HoldBot2": 1}, aw.held_counts())
inbox_before = set(os.listdir(aw.p("inbox"))) if os.path.isdir(aw.p("inbox")) else set()
r1 = aw.dispatch_once(); time.sleep(0.2); r2 = aw.dispatch_once()
check("hold: dispatch sends no wake (no webhook, no inbox write); wakes stay undelivered", r1 == 0 and r2 == 0 and len(WAKES) == n0 and aw.held_counts() == {"HoldBot1": 3, "HoldBot2": 1}
      and (set(os.listdir(aw.p("inbox"))) if os.path.isdir(aw.p("inbox")) else set()) == inbox_before)
sj = status_json(); st_txt = status_text()
check("hold: status shows reason, since and held wakes per bot", sj["hold"]["on"] and sj["hold"]["reason"] == "Generic usage 95% test" and sj["hold"]["held_wakes_by_bot"] == {"HoldBot1": 3, "HoldBot2": 1}
      and "HOLD ON since" in st_txt and "HoldBot1 3" in st_txt and "HoldBot2 1" in st_txt, st_txt)
check("hold: HOLD does not change health", sj["healthy"] == base_health)
out = run_cli(aw.cmd_hold, reason="second call")
check("hold: calling hold again keeps the original 'since' and updates the reason", aw.hold_info()["reason"] == "second call" and aw.hold_info()["since"] == h["since"] and "already on HOLD" in out)
# ensure.sh must leave HOLD alone (run hermetically: temp state dir, fake amp, fake crontab, supervisor 'up' = this process)
STUB = os.path.join(TMP, "stubbin"); os.makedirs(STUB)
open(os.path.join(STUB, "crontab"), "w").write("#!/usr/bin/env bash\n[ \"${1:-}\" = -l ] && echo '# amp-watch-ensure'\nexit 0\n"); os.chmod(os.path.join(STUB, "crontab"), 0o755)
open(os.path.join(aw.STATE, "supervisor.pid"), "w").write(str(os.getpid()))
ens_env = dict(os.environ, PATH=STUB + ":" + os.environ["PATH"])
ens = subprocess.run(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "amp_watch_ensure.sh")], env=ens_env, capture_output=True, text=True, timeout=120)
st2 = subprocess.run(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "amp_watch_ensure.sh"), "--status"], env=ens_env, capture_output=True, text=True, timeout=30)
check("ensure.sh leaves HOLD in place (and --status shows HOLD=on)", aw.hold_info() is not None and "HOLD=on" in st2.stdout, (ens.stdout, ens.stderr, st2.stdout))
ens_src = [l for l in open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "amp_watch_ensure.sh")) if not l.lstrip().startswith("#") and "echo" not in l]
check("ensure.sh no longer backs up (tar) or restores Amp creds, and has no box-baseline reference in its code",
      not any(("tar " in l) or ("amp-creds" in l) or ("box-baseline" in l) for l in ens_src) and not os.path.exists(os.path.join(TMP, "box-baseline")), [l for l in ens_src if "tar " in l or "amp-creds" in l])
# release: one batched wake per bot, exactly once
out = run_cli(aw.cmd_release)
check("release: HOLD removed, 'release' event logged with held counts", aw.hold_info() is None and len(log_events("release")) == 1 and "HoldBot1 3" in out, out)
time.sleep(0.1)
r1 = aw.dispatch_once(); r2 = aw.dispatch_once()
pl = {b: pl_ for b, pl_ in WAKEP if b.startswith("HoldBot")}
check("release: exactly one wake per bot, batched (3 items for HoldBot1, 1 for HoldBot2), nothing re-sent", r1 == 2 and r2 == 0 and len(WAKES) == n0 + 2
      and pl["HoldBot1"]["count"] == 3 and pl["HoldBot2"]["count"] == 1 and len(pl["HoldBot1"]["items"]) == 3, (r1, r2, [(b, p_["count"]) for b, p_ in WAKEP]))
check("release: wake prompt says the updates were held", pl["HoldBot1"].get("held_count") == 3 and "HOLD" in pl["HoldBot1"]["prompt"])
check("release: outbox delivered, nothing pending", aw.held_counts() == {} and aw.db().execute("SELECT COUNT(*) n FROM outbox WHERE thread_id LIKE 'T-00000000-0000-4000-8000-00000000009%' AND status='delivered'").fetchone()["n"] == 4)
check("release: when not on hold it is a no-op", "not on HOLD" in run_cli(aw.cmd_release))
# HOLD file created/removed by hand is honoured too (and logged once per edge)
aw.jsave(aw.hold_path(), {"reason": "manual", "since": aw.iso()})
mk_event(TH(5), "HoldBot3"); n1 = len(WAKES)
aw.dispatch_once(); aw.dispatch_once()
check("hold (manual file): no wake, 'hold_seen' logged once", len(WAKES) == n1 and len(log_events("hold_seen")) == 1)
os.remove(aw.hold_path()); aw.dispatch_once()
check("hold (manual file removed): held wake delivered, 'hold_ended' logged", len(WAKES) == n1 + 1 and len(log_events("hold_ended")) == 1)
rows = [{"kind": "finished", "title": f"t{i}", "account": "example-org", "thread_id": f"T-00000000-0000-4000-8000-0000000000{60 + i:02d}", "line": "finished", "last_text": "x"} for i in range(30)]
pr = aw.build_prompt("Bot", rows, "w-1", aw.load_cfg(), held_n=30)
check("wake prompt is capped at 25 listed items with an 'and N more' line", "30. [" not in pr and "25. [" in pr and "and 5 more" in pr)

# ---- HOLD exemptions (HOLD_EXEMPT): only Owner grants; exempt bots still wake during HOLD; release batches held bots only
aw.db().execute("UPDATE outbox SET status='delivered' WHERE status IN ('pending','sending')")
if os.path.exists(aw.hold_exempt_path()): os.remove(aw.hold_exempt_path())
if aw.hold_info():
    try: os.remove(aw.hold_path())
    except OSError: pass
check("exempt: missing file means no exemptions", aw.hold_exempt_names() == [] and not aw.is_hold_exempt("example-bot-2") and not os.path.exists(aw.hold_exempt_path()))
out = run_cli(aw.cmd_exempt, action="list", bot=None)
check("exempt: list on missing file notes none and that only Owner grants", "no HOLD exemption" in out and "Only Owner" in out, out)
def run_cli_exit(fn, **kw):
    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf): fn(argparse.Namespace(**kw))
        return 0, buf.getvalue(), ""
    except SystemExit as e:
        return (e.code if isinstance(e.code, int) else 1), buf.getvalue(), str(e)
rc, _o, err = run_cli_exit(aw.cmd_exempt, action="add", bot="Not A Real Bot", by="Owner", owner_ok="fixture-owner-approval")
check("exempt: add of unknown bot is refused", rc != 0 and "unknown" in err, err)
rc, _o, err = run_cli_exit(aw.cmd_exempt, action="add", bot=None, by="Owner", owner_ok="fixture-owner-approval")
check("exempt: add without --bot is refused", rc != 0 and "--bot" in err, err)
out = run_cli(aw.cmd_exempt, action="add", bot="example-bot-2", by="Owner", owner_ok="fixture-owner-approval")
check("exempt: add stores the canonical roster name (case-insensitive)", "example-bot-2" in out and aw.is_hold_exempt("EXAMPLE-BOT-2") and aw.hold_exempt_names() == ["example-bot-2"], out)
out2 = run_cli(aw.cmd_exempt, action="add", bot="EXAMPLE-BOT-2", by="Owner", owner_ok="fixture-owner-approval")
check("exempt: add of an already-exempt bot is a no-op", "already" in out2 and aw.hold_exempt_names() == ["example-bot-2"], out2)
out = run_cli(aw.cmd_exempt, action="list", bot=None)
check("exempt: list shows the bot and only-Owner note", "example-bot-2" in out and "Only Owner" in out, out)
# file parse: comments, blanks, inline comments, mixed case, unknown-to-roster names still match for dispatch
open(aw.hold_exempt_path(), "w").write("# only Owner grants these\n\n  example-bot-3  # inline\n# skip\nowner\nOWNER\n")
check("exempt: comments, blanks and case are accepted", aw.hold_exempt_names() == ["example-bot-3", "owner"]
      and aw.is_hold_exempt("example-bot-3") and aw.is_hold_exempt("OWNER") and not aw.is_hold_exempt("example-bot-2"),
      aw.hold_exempt_names())
out = run_cli(aw.cmd_exempt, action="remove", bot="example-bot-3", by="Owner", owner_ok="fixture-owner-approval")
check("exempt: remove drops the name and preserves the other", "removed" in out and aw.hold_exempt_names() == ["owner"] and not aw.is_hold_exempt("example-bot-3"), out)
out = run_cli(aw.cmd_exempt, action="remove", bot="Owner", by="Owner", owner_ok="fixture-owner-approval")
check("exempt: removing the last name deletes the file", "removed" in out and aw.hold_exempt_names() == [] and not os.path.exists(aw.hold_exempt_path()), out)
out = run_cli(aw.cmd_exempt, action="remove", bot="Owner", by="Owner", owner_ok="fixture-owner-approval")
check("exempt: remove of a bot not on the list is a no-op", "not on the HOLD-exempt list" in out, out)
help_r = subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "amp_watch.py"), "exempt", "-h"],
                        capture_output=True, text=True, env=os.environ.copy())
check("exempt: CLI help says only Owner grants these", help_r.returncode == 0 and "only owner" in (help_r.stdout + help_r.stderr).lower(), help_r.stdout + help_r.stderr)

# dispatch: exempt bot still wakes during HOLD; others stay pending; release batches held bots only
run_cli(aw.cmd_exempt, action="add", bot="example-bot-2", by="Owner", owner_ok="fixture-owner-approval")
TX = lambda i: f"T-00000000-0000-4000-8000-0000000000{80 + i:02d}"
n_ex = len(WAKES); wp0 = len(WAKEP)
run_cli(aw.cmd_hold, reason="exemption test")
for i, bot in ((1, "example-bot-2"), (2, "example-bot-2"), (3, "example-org PM"), (4, "example-org PM"), (5, "HeldOther")):
    mk_event(TX(i), bot)
r1 = aw.dispatch_once(); time.sleep(0.1); r2 = aw.dispatch_once()
ex_wakes = [p for b, p in WAKEP[wp0:] if b == "example-bot-2"]
other_wakes = [b for b, _ in WAKEP[wp0:] if b != "example-bot-2"]
check("exempt: during HOLD the exempt bot gets a normal wake; non-exempt stay pending",
      r1 == 1 and r2 == 0 and len(WAKES) == n_ex + 1 and len(ex_wakes) == 1 and ex_wakes[0].get("count") == 2
      and not ex_wakes[0].get("held_count") and not other_wakes
      and aw.held_counts() == {"example-org PM": 2, "HeldOther": 1},
      (r1, r2, len(WAKES)-n_ex, aw.held_counts(), [b for b, _ in WAKEP[wp0:]]))
sj = status_json(); st_txt = status_text()
check("exempt: status shows exempt bots when HOLD is on; held wakes omit the exempt bot",
      sj["hold"]["on"] and sj["hold"]["exempt"] == ["example-bot-2"] and sj["hold"]["held_wakes_by_bot"] == {"example-org PM": 2, "HeldOther": 1}
      and "exempt: example-bot-2" in st_txt and "example-org PM 2" in st_txt and "HeldOther 1" in st_txt and "example-bot-2" not in st_txt.split("held wakes:")[1].split("|")[0],
      (sj["hold"], st_txt))
out = run_cli(aw.cmd_release)
check("exempt: release reports only held bots (not the exempt one)", "example-org PM 2" in out and "HeldOther 1" in out and "example-bot-2" not in out and aw.hold_info() is None, out)
n_rel = len(WAKES); wp1 = len(WAKEP)
r1 = aw.dispatch_once(); r2 = aw.dispatch_once()
rel_bots = sorted(b for b, _ in WAKEP[wp1:])
rel_pl = {b: p for b, p in WAKEP[wp1:]}
check("exempt: release sends the batched wake to held bots only; exempt bot is not re-sent",
      r1 == 2 and r2 == 0 and len(WAKES) == n_rel + 2 and rel_bots == ["HeldOther", "example-org PM"]
      and rel_pl["example-org PM"].get("held_count") == 2 and rel_pl["HeldOther"].get("held_count") == 1
      and "example-bot-2" not in rel_bots and aw.held_counts() == {},
      (r1, r2, rel_bots, {b: p.get("held_count") for b, p in rel_pl.items()}))
# leave no exemption file or HOLD flag for later tests
if os.path.exists(aw.hold_exempt_path()): os.remove(aw.hold_exempt_path())
if aw.hold_info():
    try: os.remove(aw.hold_path())
    except OSError: pass
check("exempt: tests left no HOLD_EXEMPT file", not os.path.exists(aw.hold_exempt_path()) and aw.hold_exempt_names() == [])

# ---- login-expired alert: ALERT file + one device login per expiry + wake ONLY Owner (even during HOLD) + auto-clear
fake_reset(); shutil.rmtree(os.path.join(FAKE, "login_calls"), ignore_errors=True)
for fl in os.listdir(aw.STATE):
    if fl.startswith(("login-expired.", "ALERT-login", "login-alert.")): os.remove(os.path.join(aw.STATE, fl))
try: os.remove(os.path.join(FAKE, "login_calls"))
except OSError: pass
WAKEP.clear(); n1 = len(WAKES)
aw.mark_login("example-workspace", False, "Session expired")
af = aw.p("ALERT-login-expired.example-workspace"); txt = open(af).read() if os.path.exists(af) else ""
check("login alert: ALERT file has UTC time, 'fresh device login' and the device link", "(UTC time)" in txt and "+00:00" in txt and "fresh device login" in txt
      and "https://ampcode.com/auth/cli/device?user_code=TEST-example-workspace-0000" in txt, txt)
check("login alert: device login started exactly once", fake_login_calls() == ["example-workspace"], fake_login_calls())
check("login alert: ONLY Owner is woken, with the short message + link", [b for b, _ in WAKEP] == ["Owner"] and WAKEP[0][1]["type"] == "amp_watch.login_expired"
      and "Amp login expired for example-workspace; device link: https://ampcode.com/auth/cli/device?user_code=TEST-example-workspace-0000" in WAKEP[0][1]["prompt"], WAKEP)
for _ in range(3): aw.mark_login("example-workspace", False, "Session expired"); aw.login_alert("example-workspace")
check("login alert: repeated failures do not spam (one login start, one wake)", fake_login_calls() == ["example-workspace"] and len(WAKEP) == 1, (fake_login_calls(), len(WAKEP)))
check("login alert: no secrets in alert/marker/logs (only the public device link)", "refresh" not in txt.lower() and "token" not in open(aw.p("login-alert.example-workspace.json")).read().lower())
# during HOLD: normal wakes are paused but the login alert still goes to Owner
run_cli(aw.cmd_hold, reason="hold + login test"); WAKEP.clear()
aw.mark_login("example-org", False, "Session expired")
check("login alert goes out during HOLD", len(WAKEP) == 1 and WAKEP[0][0] == "Owner" and "example-org" in WAKEP[0][1]["prompt"] and aw.hold_info() is not None, WAKEP)
run_cli(aw.cmd_release); aw.dispatch_once()
# auto-clear when the login works again
aw.mark_login("example-workspace", True); aw.mark_login("example-org", True)
check("login alert: alert file + marker + flag cleared automatically once login works",
      not any(fl.startswith(("ALERT-login", "login-alert.", "login-expired.")) for fl in os.listdir(aw.STATE) if fl != "login-alert.lock"), os.listdir(aw.STATE))
aw.mark_login("example-workspace", False, "again")
check("login alert: a NEW expiry gets a new device login + wake", fake_login_calls() == ["example-workspace", "example-org", "example-workspace"] and len(WAKEP) == 2, (fake_login_calls(), len(WAKEP)))
aw.mark_login("example-workspace", True)
# the link could not be created: alert says so, retried only after 10 min, then re-notified with the link
open(os.path.join(FAKE, "LOGIN_FAIL"), "w").close(); WAKEP.clear(); c0 = len(fake_login_calls())
aw.mark_login("example-workspace", False, "x"); aw.login_alert("example-workspace")
check("login alert without a link: alert file says none yet; Owner still told once; no retry inside 10 min",
      "(none yet" in open(af).read() and len(WAKEP) == 1 and len(fake_login_calls()) == c0 + 1, (WAKEP, fake_login_calls()))
os.remove(os.path.join(FAKE, "LOGIN_FAIL"))
mm = aw.jload(aw.alert_marker("example-workspace"), {}); mm["last_try_ts"] -= 700; mm["notify_ts"] -= 700; aw.jsave(aw.alert_marker("example-workspace"), mm)
aw.login_alert("example-workspace")
check("login alert: retry after 10 min gets the link and re-notifies Owner with it", len(fake_login_calls()) == c0 + 2 and "user_code=TEST-example-workspace" in open(af).read()
      and len(WAKEP) == 2 and "TEST-example-workspace" in WAKEP[1][1]["prompt"], (fake_login_calls(), len(WAKEP)))
aw.login_alert("example-workspace"); check("login alert: and then it stays quiet", len(fake_login_calls()) == c0 + 2 and len(WAKEP) == 2)
aw.mark_login("example-workspace", True)
# sweep (what ensure.sh runs): flagged without marker -> alert; clean account with leftovers -> cleared
aw.jsave(aw.p("login-expired.example-bot-3"), {"account": "example-bot-3"}); WAKEP.clear()
res = aw.login_alert_sweep()
check("sweep: flag without alert raises the alert", os.path.exists(aw.p("ALERT-login-expired.example-bot-3")) and "example-bot-3" in res and len(WAKEP) == 1, res)
os.remove(aw.p("login-expired.example-bot-3")); res = aw.login_alert_sweep()
check("sweep: no flag but leftover alert -> cleared", not os.path.exists(aw.p("ALERT-login-expired.example-bot-3")) and res.get("example-bot-3") == "cleared", res)
# daemon start: probe every login (fast detection after a restore)
fake_reset(); open(os.path.join(FAKE, "EXPIRED"), "w").close(); WAKEP.clear(); c0 = len(fake_login_calls())
aw.startup_login_check(aw.load_cfg(), join_s=40)
check("daemon start: all 3 expired logins -> 3 ALERT files, 3 device logins, 3 Owner wakes",
      all(os.path.exists(aw.p(f"ALERT-login-expired.{a_}")) for a_ in aw.cfg_accounts()) and len(fake_login_calls()) == c0 + 3 and len(WAKEP) == 3 and all(b == "Owner" for b, _ in WAKEP),
      (os.listdir(aw.STATE), fake_login_calls(), len(WAKEP)))
aw.startup_login_check(aw.load_cfg(), join_s=40)
check("daemon start again while still expired: no second device login / wake", len(fake_login_calls()) == c0 + 3 and len(WAKEP) == 3)
os.remove(os.path.join(FAKE, "EXPIRED")); aw.kv_set("probe:example-bot-3", 0)
aw.startup_login_check(aw.load_cfg(), join_s=40)
check("daemon start with working logins clears the alerts", not any(fl.startswith(("ALERT-login", "login-expired.")) for fl in os.listdir(aw.STATE)), os.listdir(aw.STATE))
cd_ = os.path.join(aw.AMP_CRED_ROOT, "example-bot-3"); shutil.move(cd_, cd_ + ".gone"); WAKEP.clear()
aw.startup_login_check(aw.load_cfg(), join_s=40)
check("daemon start: a wiped credential dir is treated as expired (alert + Owner wake)", os.path.exists(aw.p("ALERT-login-expired.example-bot-3")) and len(WAKEP) == 1, WAKEP)
shutil.move(cd_ + ".gone", cd_); aw.mark_login("example-bot-3", True)
check("tests never touched the real .amp dir or real amp (HOLD/login section)", real_untouched())

# ---------------------------------------------------------------- 4c. Amp API keys (env > local file > 1Password; no secret in output/logs)
import amp_api_keys as aak
TEST_KEYS = {
    "example-bot-3": "TESTKEY_example-bot-3_aaaabbbbccccddddeeeeffffgggghhhhIIIIJJJJKKKK",
    "example-org":  "TESTKEY_example-org_lllmmmnnnoopppqqqrrrssstttuuuuvvvvwwwwxxxxyyyy",
    "example-workspace":   "TESTKEY_example-workspace_zzzz0000111122223333444455556666777788889999aaaa",
}
def assert_no_secret(text, *keys):
    blob = text if isinstance(text, str) else json.dumps(text, default=str)
    return all(k not in blob for k in keys)

# resolve: no key -> device-login
for _a in aw.ACCOUNTS:
    check(f"auth mode default is device-login ({_a})", aak.auth_mode(_a) == "device-login" and not aak.has_api_key(_a), aak.public_meta(_a))

# set-api-key --from-env stores mode 600, does not echo the key
os.environ["AMP_TEST_KEY_EXAMPLE_BOT_3"] = TEST_KEYS["example-bot-3"]
out = run_cli(aw.cmd_set_api_key, account="example-bot-3", from_env="AMP_TEST_KEY_EXAMPLE_BOT_3")
path = aak.keys_file()
mode = oct(os.stat(path).st_mode & 0o777)
stored = aak.load_keys_file()
check("set-api-key: stored in temp file mode 600", mode == "0o600" and stored.get("example-bot-3") == TEST_KEYS["example-bot-3"] and path.startswith(TMP), (mode, path))
check("set-api-key: stdout has length/presence only, not the key", "length " + str(len(TEST_KEYS["example-bot-3"])) in out and "example-bot-3" in out and assert_no_secret(out, TEST_KEYS["example-bot-3"]), out)
check("set-api-key: log has no key value", assert_no_secret(log_events("api_key_stored"), TEST_KEYS["example-bot-3"]) and log_events("api_key_stored"))
os.environ.pop("AMP_TEST_KEY_EXAMPLE_BOT_3", None)

# env wins over file
os.environ["AMP_API_KEY_EXAMPLE_BOT_3"] = TEST_KEYS["example-bot-3"] + "_FROMENV"
m = aak.resolve_meta("example-bot-3")
check("resolve: env var wins over the local file", m["source"] == "env" and m["value"] == TEST_KEYS["example-bot-3"] + "_FROMENV" and m["mode"] == "api-key", {k: m[k] for k in ("source", "mode", "length")})
os.environ.pop("AMP_API_KEY_EXAMPLE_BOT_3", None)
m = aak.resolve_meta("example-bot-3")
check("resolve: local file used when env is absent", m["source"] == "file" and m["value"] == TEST_KEYS["example-bot-3"] and m["mode"] == "api-key", {k: m[k] for k in ("source", "mode", "length")})

# amp_env exports AMP_API_KEY for that account and strips other accounts' env vars
os.environ["AMP_API_KEY_EXAMPLE_ORG"] = TEST_KEYS["example-org"]
e = aw.amp_env("example-bot-3")
check("amp_env: AMP_API_KEY set from the file for example-bot-3", e.get("AMP_API_KEY") == TEST_KEYS["example-bot-3"] and "AMP_API_KEY_EXAMPLE_ORG" not in e and "AMP_API_KEY_EXAMPLE_BOT_3" not in e)
e2 = aw.amp_env("example-org")
check("amp_env: example-org uses its env key (not example-bot-3's)", e2.get("AMP_API_KEY") == TEST_KEYS["example-org"])
os.environ.pop("AMP_API_KEY_EXAMPLE_ORG", None)
e3 = aw.amp_env("example-workspace")
check("amp_env: no key for example-workspace -> AMP_API_KEY absent, device-login fallback", "AMP_API_KEY" not in e3 and aw.auth_mode("example-workspace") == "device-login")

# amp() actually passes the key to amp (length recorded, not the value)
fake_reset()
aw.kv_set("probe:example-bot-3", 0); aw.mark_login("example-bot-3", True)
rc, _o, _e = aw.amp("example-bot-3", ["threads", "list", "--json", "--limit", "1"], probe=True)
cs = fake_calls()
check("amp() child sees AMP_API_KEY (length only recorded)", rc == 0 and cs and cs[-1]["has_api_key"] is True and cs[-1]["api_key_len"] == len(TEST_KEYS["example-bot-3"]), cs[-1] if cs else None)
check("fake amp log does not contain the key", assert_no_secret(open(os.path.join(FAKE, "calls.jsonl")).read() if os.path.exists(os.path.join(FAKE, "calls.jsonl")) else "", *TEST_KEYS.values()))

# status shows auth mode
stj = status_json(); stt = status_text()
check("status json: example-bot-3 auth=api-key, example-workspace auth=device-login", stj["streams"]["example-bot-3"]["auth"] == "api-key" and stj["streams"]["example-workspace"]["auth"] == "device-login", {a: stj["streams"][a].get("auth") for a in aw.ACCOUNTS if a in stj["streams"]})
check("status text names auth mode and does not contain the key", "auth api-key" in stt and "auth device-login" in stt and assert_no_secret(stt, *TEST_KEYS.values()), stt)

# startup: wiped cred dir + working API key is healthy (no alert)
cd_ = os.path.join(aw.AMP_CRED_ROOT, "example-bot-3"); shutil.move(cd_, cd_ + ".gone")
for fl in list(os.listdir(aw.STATE)):
    if fl.startswith(("login-expired.", "ALERT-login", "login-alert.")): os.remove(os.path.join(aw.STATE, fl))
WAKEP.clear(); fake_reset()
aw.startup_login_check(aw.load_cfg(), join_s=40)
check("startup: wiped cred dir with a working API key stays healthy (no alert, no device login)",
      not os.path.exists(aw.p("ALERT-login-expired.example-bot-3")) and not aw.login_flagged("example-bot-3") and len(WAKEP) == 0,
      (os.listdir(aw.STATE), fake_login_calls(), len(WAKEP)))
# and without a key, the existing behaviour still holds for a different account (example-workspace has no key)
cd_e = os.path.join(aw.AMP_CRED_ROOT, "example-workspace"); shutil.move(cd_e, cd_e + ".gone"); WAKEP.clear()
aw.startup_login_check(aw.load_cfg(), join_s=40)
check("startup: wiped cred dir with no API key is still expired + Owner wake", os.path.exists(aw.p("ALERT-login-expired.example-workspace")) and len(WAKEP) == 1, WAKEP)
shutil.move(cd_ + ".gone", cd_); shutil.move(cd_e + ".gone", cd_e); aw.mark_login("example-workspace", True); aw.mark_login("example-bot-3", True)

# resolve: 1Password is used when env and file miss; recovered key is persisted locally
os.environ.pop("AMP_OP_DISABLED", None)
fake_op = os.path.join(TMP, "bin", "op")
fake_op_store = os.path.join(TMP, "fake_op_items.json")
json.dump({aak.OP_ITEM_TITLE["example-workspace"]: TEST_KEYS["example-workspace"]}, open(fake_op_store, "w"))
FAKE_OP_PY = """#!/usr/bin/env python3
import json, os, sys
store = os.environ["FAKE_OP_STORE"]
items = json.load(open(store)) if os.path.exists(store) else {}
argv = sys.argv[1:]
def save(d):
    json.dump(d, open(store, "w"))
if argv[:1] == ["whoami"]:
    print("User Type: SERVICE_ACCOUNT"); sys.exit(0)
if argv[:2] == ["item", "get"]:
    title = argv[2]; reveal = "--reveal" in argv
    if title in items:
        if reveal: print(items[title]); sys.exit(0)
        print("ITEM"); sys.exit(0)
    sys.exit(1)
if argv[:2] == ["item", "create"] or argv[:2] == ["item", "edit"]:
    tpl = None
    if "--template" in argv: tpl = argv[argv.index("--template") + 1]
    d = json.load(open(tpl))
    val = None
    for f in d.get("fields") or []:
        if f.get("label") in ("credential", "password") or f.get("id") in ("credential", "password"):
            val = f.get("value")
    if not val: sys.exit(2)
    items[d["title"]] = val; save(items); print("OK"); sys.exit(0)
sys.exit(2)
"""
open(fake_op, "w").write(FAKE_OP_PY)
os.chmod(fake_op, 0o755)
os.environ["AMP_OP_BIN"] = fake_op
os.environ["FAKE_OP_STORE"] = fake_op_store
# file has example-bot-3 only; example-workspace should come from op and be persisted
m = aak.resolve_meta("example-workspace")
check("resolve: 1Password used when env and file miss", m["source"] == "op" and m["value"] == TEST_KEYS["example-workspace"] and m["mode"] == "api-key", {k: m[k] for k in ("source", "mode", "length")})
check("resolve: key recovered from 1Password is persisted to the local file", aak.load_keys_file().get("example-workspace") == TEST_KEYS["example-workspace"])
# store also writes to 1Password
meta = aak.store_api_key("example-org", TEST_KEYS["example-org"])
check("store: 1Password write reported ok", meta["op"] is True and meta["op_status"] in ("created", "updated") and json.load(open(fake_op_store)).get(aak.OP_ITEM_TITLE["example-org"]) == TEST_KEYS["example-org"], meta)
# disable op again
os.environ["AMP_OP_DISABLED"] = "1"
os.environ.pop("AMP_OP_BIN", None)

# amp_env.sh exports the key (present/length only in the test output)
sh_env = dict(os.environ)
sh_env.pop("AMP_API_KEY", None)
for _v in aak.API_KEY_ENV.values():
    sh_env.pop(_v, None)
_amp_env_sh = os.path.join(os.path.dirname(os.path.abspath(__file__)), "amp_env.sh")
sh_env = dict(sh_env, AMP_ENV_SH=_amp_env_sh)
rsh = subprocess.run(
    ["bash", "-c",
     "set +x; . \"$AMP_ENV_SH\" example-bot-3; python3 -c \"import os; k=os.environ.get('AMP_API_KEY', ''); print('present', int(bool(k)), 'length', len(k))\""],
    env=sh_env, capture_output=True, text=True, timeout=30)
check("amp_env.sh: exports AMP_API_KEY from the local file (length only)", rsh.returncode == 0 and f"present 1 length {len(TEST_KEYS['example-bot-3'])}" in rsh.stdout, (rsh.returncode, rsh.stdout, rsh.stderr))
check("amp_env.sh: no key in stdout/stderr", assert_no_secret(rsh.stdout + rsh.stderr, *TEST_KEYS.values()), rsh.stdout)

# ensure.sh is quiet for an account that has an API key even with no secrets.json
STUB = os.path.join(TMP, "stubbin"); os.makedirs(STUB, exist_ok=True)
if not os.path.exists(os.path.join(STUB, "crontab")):
    open(os.path.join(STUB, "crontab"), "w").write("#!/usr/bin/env bash\n[ \"${1:-}\" = -l ] && echo '# amp-watch-ensure'\nexit 0\n"); os.chmod(os.path.join(STUB, "crontab"), 0o755)
open(os.path.join(aw.STATE, "supervisor.pid"), "w").write(str(os.getpid()))
# example-bot-3 has a key; example-workspace does too now (persisted from op). Remove example-workspace key to assert the warning still appears for a key-less account.
keys_now = aak.load_keys_file(); keys_now.pop("example-workspace", None)
aak._atomic_write_json(aak.keys_file(), {"version": 1, "keys": keys_now})
ens_env = dict(os.environ, PATH=STUB + ":" + os.environ["PATH"])
ens = subprocess.run(["bash", os.path.join(os.path.dirname(os.path.abspath(__file__)), "amp_watch_ensure.sh")], env=ens_env, capture_output=True, text=True, timeout=120)
check("ensure.sh: no 'no saved login' warning for an account with an API key", "example-bot-3 has no saved login and no API key" not in (ens.stdout + ens.stderr), (ens.stdout, ens.stderr))
check("ensure.sh: still warns for an account with neither key nor secrets.json", "example-workspace has no saved login and no API key" in (ens.stdout + ens.stderr), (ens.stdout, ens.stderr))
check("ensure.sh / api-key tests never leaked a key and never touched real creds", assert_no_secret((ens.stdout or "") + (ens.stderr or ""), *TEST_KEYS.values()) and real_untouched())

# drop synthetic keys from the process so later checks cannot leak them into report output
for _k in [k for k in os.environ if k.startswith("AMP_API_KEY") or k.startswith("AMP_TEST_KEY")]:
    os.environ.pop(_k, None)

import amp_watch_report as rp
shutil.rmtree(os.path.join(TMP, "logs")); os.makedirs(os.path.join(TMP, "logs"), mode=0o700)
now = dt.datetime.now(aw.UTC)
def W(minutes_ago, ev, **kw):
    ts = (now - dt.timedelta(minutes=minutes_ago)).isoformat(timespec="seconds")
    aw.log(ev, ts_override=ts, **kw)
for i, lat in enumerate([10, 20, 30, 40, 100]):
      W(100 - i, "wake", bot="example-workspace", transport="webhook", count=1, http=200, retries=0, items=[{"thread": "T-00000000-0000-4000-8000-000000000095", "kind": "finished", "latency_s": lat, "queue_s": 5}])
W(50, "wake_failed", bot="example-org PM", transport="webhook", attempt=1, http=500, detail="http 500 boom")
for i in range(4): W(40 - i, "export_error", thread=T, account="example-org", error="Too many full reads of this thread. Try again in a minute.", rate_limited=True)
W(30, "stream_end", account="example-workspace", reason="exited", uptime_s=12, err="x")
W(25, "reconcile_done", checked=20, duration_s=31.5, ok=20, errors=0, rate_limited=0, coalesced=0, new_events=1)
W(20, "health", rss_mb=50, fds=20, db_kb=100, wal_kb=10, subs=5, open_threads=1, undelivered=0)
W(10, "health", rss_mb=52, fds=21, db_kb=100, wal_kb=12, subs=5, open_threads=1, undelivered=0)
W(5, "refused", by="example-org PM", action="start", account="example-org", reason="nope")
a = argparse.Namespace(since="24h", since_last=False, mark=False, json=False)
buf = io.StringIO()
with contextlib.redirect_stdout(buf): rp.run(a, TMP, aw.UTC)
out = buf.getvalue()
check("report: sections present", all(x in out for x in ("== Events", "== Errors & warnings", "== Wakes per bot", "== Noisy", "== Streams", "== Reconcile", "== Resources", "== Anomalies")), out[:200])
check("report: per-bot p50/p95", "example-workspace" in out and "p50 30s" in out and "p95 88s" in out, [l for l in out.splitlines() if "example-workspace" in l])
check("report: grouped errors with count", "4x export_error" in out and "[WARN]" in out)
check("report: rate-limit anomaly flagged", "rate-limit" in out.split("== Anomalies")[1])
check("report: failed wake anomaly", "example-org PM: 1 failed wake" in out)
check("report: refusal counted", "REFUSED: 1" in out)
marker = os.path.join(TMP, "last-review")
a = argparse.Namespace(since=None, since_last=True, mark=True, json=False)
buf = io.StringIO()
with contextlib.redirect_stdout(buf): rp.run(a, TMP, aw.UTC)
check("report: --since-last w/o marker falls back to 24h", "no marker yet" in buf.getvalue())
check("report --mark writes marker", os.path.exists(marker))
W(0, "wake", bot="Owner", transport="inbox-file", count=1, http=None, items=[{"latency_s": 7, "queue_s": 7}])
import time; time.sleep(1.1)
W(0, "wake", bot="example-bot", transport="webhook", count=2, http=200, items=[{"latency_s": 9, "queue_s": 9}])
a = argparse.Namespace(since=None, since_last=True, mark=False, json=False)
buf = io.StringIO()
with contextlib.redirect_stdout(buf): rp.run(a, TMP, aw.UTC)
o = buf.getvalue()
check("report: --since-last only shows records after the marker", "since last review" in o and "example-bot" in o and "example-workspace" not in o, o[:300])
a = argparse.Namespace(since="24h", since_last=False, mark=False, json=True)
buf = io.StringIO()
with contextlib.redirect_stdout(buf): rp.run(a, TMP, aw.UTC)
check("report --json parses", "anomalies" in json.loads(buf.getvalue()))

# jsave must repair modes on both an existing destination and a stale temporary file.
jsave_target = os.path.join(TMP, "jsave-mode.json")
with open(jsave_target, "w") as f: f.write("old\n")
os.chmod(jsave_target, 0o644)
with open(jsave_target + ".tmp", "w") as f: f.write("stale\n")
os.chmod(jsave_target + ".tmp", 0o644)
aw.jsave(jsave_target, {"ok": True})
check("jsave: replaces existing target and stale tmp with mode 600",
      oct(os.stat(jsave_target).st_mode & 0o777) == "0o600"
      and not os.path.exists(jsave_target + ".tmp")
      and json.load(open(jsave_target)) == {"ok": True})

shutil.rmtree(TMP, ignore_errors=True)
print(f"\n{'ALL PASSED' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
