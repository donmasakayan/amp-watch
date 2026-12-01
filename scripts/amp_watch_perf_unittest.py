#!/usr/bin/env python3
"""Offline tests for the Nov 24 amp_watch perf changes: (1) idle skip in reconcile via `amp threads list` fingerprints + bounded
stream-retry; (2) giant export lane. Stall detection must keep working. Temp state dir, fake amp, no real Amp calls, no real wakes.
Run: python3 amp_watch_perf_unittest.py (exit 0 = pass)."""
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
# fake amp: `threads list` answers from FAKE/list_all.json (+ list_live.json without --include-archived); `threads export` prints {} after
# sleeping FAKE/slow-<tid> seconds (default 0.05). Records every call with overlap detection per account. Anything else exits 9 (and is recorded).
open(os.environ["AMP_BIN"], "w").write("""#!/usr/bin/env python3
import os, sys, time, json
acct = os.path.basename(os.path.dirname(os.environ["XDG_DATA_HOME"])); T = os.environ["FAKE_AMP_DIR"]; a = sys.argv[1:]
def rec(ev, **k):
    with open(os.path.join(T, "calls.jsonl"), "a") as f: f.write(json.dumps({"t": time.time(), "acct": acct, "ev": ev, "argv": a[:10], **k}) + "\\n")
d = os.path.join(T, "active-" + acct)
try: os.mkdir(d); mine = True
except FileExistsError: rec("OVERLAP"); mine = False
rec("start")
try:
    if a[:2] == ["threads", "list"]:
        if os.path.exists(os.path.join(T, "LIST_FAIL")): sys.stderr.write("Error: boom\\\\n"); sys.exit(1)
        f = "list_all.json" if "--include-archived" in a else "list_live.json"
        rows = json.load(open(os.path.join(T, f))) if os.path.exists(os.path.join(T, f)) else []
        lim = int(a[a.index("--limit") + 1]) if "--limit" in a else 100
        if lim > 500: sys.stderr.write("Error: --limit must be an integer <= 500\\n"); sys.exit(1)
        off = int(a[a.index("--offset") + 1]) if "--offset" in a else 0
        print(json.dumps(rows[off:off + lim]))
    elif a[:2] == ["threads", "export"]:
        sl = os.path.join(T, "slow-" + a[2]); time.sleep(float(open(sl).read()) if os.path.exists(sl) else 0.05); print("{}")
    else:
        rec("UNEXPECTED"); sys.exit(9)
finally:
    rec("end")
    if mine:
        try: os.rmdir(d)
        except OSError: pass
""")
os.chmod(os.environ["AMP_BIN"], 0o755)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import amp_watch as aw
assert aw.AMP_BIN.startswith(TMP) and aw.AMP_CRED_ROOT.startswith(TMP), "refusing to run against real amp/creds"
import threading, time
REAL_SNAPSHOT = aw.snapshot

FAILS = []
def check(name, cond, extra=""):
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(extra)) if (extra and not cond) else ""))
    if not cond: FAILS.append(name)
REAL_NOW_DT, REAL_NOW_TS = aw.now_dt, aw.now_ts
CLOCK = {"t": None}
def set_clock(t):
    CLOCK["t"] = t; aw.now_ts = lambda: CLOCK["t"]; aw.now_dt = lambda: dt.datetime.fromtimestamp(CLOCK["t"], aw.UTC)
def real_clock(): aw.now_ts, aw.now_dt = REAL_NOW_TS, REAL_NOW_DT
def reset_gate(): aw.EXPORT_GATE.clear(); aw.PENDING_EVAL.clear(); aw.GONE.clear(); aw.STUCK_RETRY.clear(); aw.INFLIGHT.clear()
def fake_calls():
    try: return [json.loads(l) for l in open(os.path.join(FAKE, "calls.jsonl"))]
    except OSError: return []
def records():
    out = []
    d = os.path.join(TMP, "logs")
    for fn in sorted(os.listdir(d)) if os.path.isdir(d) else []:
        for l in open(os.path.join(d, fn)):
            try: out.append(json.loads(l))
            except ValueError: pass
    return out
json.dump(generic_config(batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0), open(os.path.join(TMP, "config.json"), "w"))
def set_cfg(**kw):
    c = json.load(open(os.path.join(TMP, "config.json"))); c.update(kw); json.dump(c, open(os.path.join(TMP, "config.json"), "w"))
WAKES = []
aw.transport_send = lambda cfg, bot, payload: (WAKES.append((bot, payload)) or aw.inbox_write(bot, payload) or (True, True, "stub", "http 200"))

# ================================================================ 1. idle skip (reconcile uses `threads list` as a cheap change check)
SN = {}; EXPORTS = []
def snap(tid, state="finished", mid="M-1", mins_ago=25, archived=False, nmsgs=9):
    SN[tid] = {"tid": tid, "title": "thread " + tid[-4:], "state": state, "raw_state": "idle", "msg_id": mid, "stype": None, "stop": None,
               "activity": dt.datetime.fromtimestamp(aw.now_ts() - mins_ago * 60, aw.UTC).isoformat(), "nmsgs": nmsgs, "text": "Blocked on Owner.",
               "status_msg": "", "executor": "x", "archived": archived}
def stub_snapshot(acct, tid, timeout=90, lock=True):
    if CLOCK["t"] is not None: set_clock(CLOCK["t"] + 1)    # an export takes time: it always ends after the list call that preceded it
    EXPORTS.append((tid, timeout, lock)); return dict(SN[tid])
aw.snapshot = stub_snapshot
LIST = {}   # tid -> {"updated", "messageCount", "archived"}
def write_lists():
    allx = [{"id": k, "title": "t", "updated": v["updated"], "messageCount": v["messageCount"]} for k, v in sorted(LIST.items(), key=lambda kv: kv[1]["updated"], reverse=True)]
    json.dump(allx, open(os.path.join(FAKE, "list_all.json"), "w"))
    json.dump([x for x in allx if not LIST[x["id"]].get("archived")], open(os.path.join(FAKE, "list_live.json"), "w"))
A, B, C, D, E = (f"T-00000000-0000-4000-8000-0000000000{i:02d}" for i in range(1, 6))
t0 = dt.datetime(2026, 11, 24, 12, 0, tzinfo=aw.UTC).timestamp(); set_clock(t0)
c = aw.db()
tcols = {r[1] for r in c.execute("PRAGMA table_info(threads)")}
check("migration: threads gain nmsgs/export_ms/list_fp/list_fp_ts/last_check_at", {"nmsgs", "export_ms", "list_fp", "list_fp_ts", "last_check_at"} <= tcols, tcols)
for tid in (A, B, C, D):
    c.execute("INSERT INTO subs(thread_id,account,bot,created_at) VALUES(?,?,?,?)", (tid, "example-workspace", "example-bot-2", aw.iso()))
    snap(tid); LIST[tid] = {"updated": "2026-11-24T03:00:00.000Z", "messageCount": 9}
c.execute("INSERT INTO subs(thread_id,account,bot,created_at) VALUES(?,?,?,?)", (E, "example-workspace", "example-bot-2", aw.iso())); snap(E)   # E: never in the list
snap(D, state="working"); write_lists()
def recon():
    EXPORTS.clear(); reset_gate(); aw.reconcile("test"); return sorted(t for t, _, _ in EXPORTS)
got = recon()
check("first reconcile: every followed thread exported once (fingerprints new)", got == sorted([A, B, C, D, E]), got)
set_clock(t0 + 900); got = recon()
check("second reconcile, nothing changed: only the working thread (D) and the not-listed one (E) are exported", got == sorted([D, E]), got)
rd = [r for r in records() if r["event"] == "reconcile_done"][-1]
check("reconcile_done logs skipped_unchanged=3 and reasons", rd.get("skipped_unchanged") == 3 and rd.get("skip_reasons", {}).get("unchanged") == 3, rd)
lc = c.execute("SELECT last_check_at FROM threads WHERE thread_id=?", (A,)).fetchone()["last_check_at"]
check("skipped thread records last_check_at (cheap check time)", lc == t0 + 900, lc)
calls = fake_calls()
lists = [x for x in calls if x["ev"] == "start" and x["argv"][:2] == ["threads", "list"] and "1" not in x["argv"]]   # not the login probe (--limit 1)
check("cheap check = 2 `threads list` calls per account per reconcile (4 over 2 reconciles), one with --include-archived",
      len(lists) == 4 and sum(1 for x in lists if "--include-archived" in x["argv"]) == 2, [x["argv"] for x in lists])
check("no `amp threads export` reached the fake binary (exports here are stubbed; skipped ones never run)", not any(x["argv"][:2] == ["threads", "export"] for x in calls))
check("fake amp never saw anything but threads list (no start/continue)", not any(x["ev"] == "UNEXPECTED" for x in calls))
# new activity on A (Owner or a bot replied): updated + count change -> exported on the next reconcile, then skipped again
LIST[A] = {"updated": "2026-11-24T04:20:00.000Z", "messageCount": 12}; snap(A, mid="M-2", mins_ago=1); write_lists()
set_clock(t0 + 1800); got = recon()
check("thread changed (new message) -> re-exported immediately, others still skipped", got == sorted([A, D, E]), got)
ev = c.execute("SELECT COUNT(*) n FROM events WHERE thread_id=? AND key LIKE ?", (A, "%M-2")).fetchone()["n"]
check("the change produced its finished event (wake not lost)", ev == 1, ev)
set_clock(t0 + 2700); got = recon()
check("after the re-export, A is back to skipped", A not in got, got)
# message count changes but updated does not -> still counts as a change
LIST[B]["messageCount"] = 10; write_lists(); set_clock(t0 + 3600); got = recon()
check("messageCount change alone -> re-exported", B in got, got)
# archive B: absent from the live list -> fingerprint flips -> exported -> archived recorded
LIST[B]["archived"] = True; snap(B, archived=True); write_lists(); set_clock(t0 + 4500); got = recon()
arch = c.execute("SELECT archived FROM threads WHERE thread_id=?", (B,)).fetchone()["archived"]
check("archive detected cheaply (in --include-archived only) -> exported, archived=1", B in got and arch == 1, (got, arch))
# list call fails -> fall back to exporting everything (old behaviour)
open(os.path.join(FAKE, "LIST_FAIL"), "w").close(); set_clock(t0 + 5400); got = recon(); os.remove(os.path.join(FAKE, "LIST_FAIL"))
check("list call fails -> every thread exported as before (never silently skipped)", got == sorted([A, B, C, D, E]), got)
check("list failure logged", any(r["event"] == "idle_list_error" for r in records()))
# full refresh backstop: unchanged fingerprint but last export older than idle_full_export_s
set_clock(t0 + 6300); recon()                         # settle
set_clock(t0 + 5400 + 21600 + 60); got = recon()
check("6 h backstop: unchanged idle thread is fully re-exported anyway", C in got, got)
# disabled -> old behaviour
set_cfg(idle_skip_enabled=False); set_clock(t0 + 30000); got = recon(); set_cfg(idle_skip_enabled=True)
check("idle_skip_enabled=false -> every thread exported", got == sorted([A, B, C, D, E]), got)
# paging: Amp caps --limit at 500; a small page size still sees every thread (offset paging), and an over-large limit is clamped
set_cfg(idle_list_limit=2); set_clock(t0 + 30500); recon()
open(os.path.join(FAKE, "calls.jsonl"), "w").close(); set_clock(t0 + 30600); got = recon()
pg = [x["argv"] for x in fake_calls() if x["ev"] == "start" and "--offset" in x["argv"]]
check("paging: 2-per-page lists walk offsets 0,2,4 and still skip unchanged threads", any(a_[-1] == "4" for a_ in pg) and got == sorted([D, E]), (pg, got))
set_cfg(idle_list_limit=1000); open(os.path.join(FAKE, "calls.jsonl"), "w").close(); set_clock(t0 + 30700); got = recon()
check("limit clamped to Amp's max 500 (no list error, skip still works)", not any(x["ev"] == "start" and "1000" in x["argv"] for x in fake_calls()) and got == sorted([D, E]), got)
set_cfg(idle_list_limit=500)
# a thread with a retry pending is never skipped
set_clock(t0 + 31000); recon(); aw.STUCK_RETRY[C] = (aw.now_ts() + 999, 1)
EXPORTS.clear(); aw.PENDING_EVAL.clear(); aw.EXPORT_GATE.clear(); aw.reconcile("test")
check("thread with a pending stream retry is not skipped", C in [t for t, _, _ in EXPORTS], EXPORTS)
aw.STUCK_RETRY.clear()

# ================================================================ 2. stall detection keeps working while exports are skipped
c.execute("DELETE FROM stalls"); c.execute("DELETE FROM outbox"); c.execute("UPDATE subs SET closed_at='x' WHERE thread_id<>?", (C,))
T0 = t0 + 40000; set_clock(T0); snap(C, mid="M-c1", mins_ago=30); LIST[C] = {"updated": "2026-11-24T05:00:00.000Z", "messageCount": 30}; write_lists()
recon()                                                     # fingerprint changed -> exported (fresh episode M-c1)
set_clock(T0 + 900); recon()                                # skipped
set_clock(T0 + 3600); recon()                               # skipped; last full export is now 60 min old (> 45 min stale window)
lev = c.execute("SELECT last_eval_at, last_check_at FROM threads WHERE thread_id=?", (C,)).fetchone()
check("setup: last export ~60 min old, cheap check fresh", aw.now_ts() - lev["last_eval_at"] >= 3500 and aw.now_ts() - lev["last_check_at"] < 30, dict(lev))
acts = aw.stall_scan()
check("STALLED still raised when only the cheap check is fresh (not skip:stale-data)", ("example-bot-2", C, "notify") in acts, acts)
c.execute("UPDATE threads SET last_check_at=NULL WHERE thread_id=?", (C,))
c.execute("DELETE FROM stalls"); c.execute("DELETE FROM outbox"); c.execute("DELETE FROM events WHERE kind='stalled'")
acts = aw.stall_scan()
check("no fresh data at all (no export, no cheap check in 45 min) -> skip:stale-data as before", ("example-bot-2", C, "skip:stale-data") in acts, acts)
set_clock(T0 + 3700); recon(); acts = aw.stall_scan()
check("next cheap check makes it fresh again -> notify", ("example-bot-2", C, "notify") in acts, acts)
aw.dispatch_once(); n1 = len(WAKES)
# 2 h re-notify while exports are skipped
set_clock(T0 + 3700 + 7200 + 5); recon(); acts = aw.stall_scan()
check("2 h re-notify still fires with exports skipped", ("example-bot-2", C, "renotify") in acts, acts)
aw.dispatch_once()
# 30-min verify of a 'continued' claim that is not true (thread never moved): reopened
aw.stall_resolve(C, "example-bot-2", "continued")
set_clock(aw.now_ts() + 31 * 60); recon(); acts = aw.stall_scan()
check("30-min verify: unproven 'continued' claim is re-raised while skipped", ("example-bot-2", C, "reopen") in acts, acts)
aw.dispatch_once()
# 24 h blocker recheck
aw.stall_resolve(C, "example-bot-2", "blocker", "waiting on Owner")
set_clock(aw.now_ts() + 24 * 3600 + 60); recon(); acts = aw.stall_scan()
check("24 h blocker recheck still fires (cheap checks keep data fresh)", ("example-bot-2", C, "reopen") in acts, acts)
aw.dispatch_once()
# the thread moves: fingerprint changes -> export -> new episode -> stall auto-clears
LIST[C] = {"updated": "2026-11-26T05:00:00.000Z", "messageCount": 34}; snap(C, state="working", mid="M-c2", mins_ago=0); write_lists()
recon(); acts = aw.stall_scan()
check("thread moved -> re-exported and stall auto-cleared", any(a[2].startswith("cleared:") for a in acts if a[1] == C), acts)
# done closes it
snap(C, mid="M-c3", mins_ago=30); LIST[C]["updated"] = "2026-11-26T06:00:00.000Z"; write_lists(); recon()
aw.stall_resolve(C, "example-bot-2", "done", "goal reached")
check("done closes the follow", c.execute("SELECT closed_at FROM subs WHERE thread_id=? AND bot='example-bot-2'", (C,)).fetchone()["closed_at"] is not None)
check("stall wakes only to stub transport for example-bot-2", {b for b, _ in WAKES} <= {"example-bot-2"} and len(WAKES) >= n1 + 3, (len(WAKES), n1))
c.execute("UPDATE subs SET closed_at=NULL")

# ================================================================ 3. stream-retry loop is bounded (generic fixture: many exports in a day)
reset_gate(); EXPORTS.clear(); F = "T-00000000-0000-4000-8000-000000000010"
c.execute("INSERT INTO subs(thread_id,account,bot,created_at) VALUES(?,?,?,?)", (F, "example-workspace", "Owner", aw.iso()))
snap(F, state="working", mins_ago=0)
set_clock(t0 + 200000)
aw.evaluate("example-workspace", F, "stream", stream_says_done=True)
ticks = 0
for i in range(400):                 # 400 ticks x 30 s = 3.3 h of the tick loop's retry logic; export always says 'working'
    set_clock(aw.now_ts() + 30); snap(F, state="working", mins_ago=0)
    with aw._retry_lock: due = [tid for tid, (ts, n) in aw.STUCK_RETRY.items() if ts <= aw.now_ts()]
    for tid in due:
        if aw.gate_wait(tid) > 0 or tid in aw.INFLIGHT: continue
        aw.evaluate("example-workspace", tid, "stream-retry", stream_says_done=True); ticks += 1
nf = sum(1 for t, _, _ in EXPORTS if t == F)
check("stream-retry stops after 8 retries (was: every tick forever)", nf <= 9 and ticks == 8 and F not in aw.STUCK_RETRY, (nf, ticks))
check("exhaustion logged", any(r["event"] == "stream_retry_exhausted" and r.get("thread") == F for r in records()))
c.execute("DELETE FROM subs WHERE thread_id=?", (F,))

# ================================================================ 4. giant lane
reset_gate()
c.execute("INSERT OR REPLACE INTO threads(thread_id,account,state,nmsgs,export_ms) VALUES('T-00000000-0000-4000-8000-000000000020','example-org','finished',15000,500)")
c.execute("INSERT OR REPLACE INTO threads(thread_id,account,state,nmsgs,export_ms) VALUES('T-00000000-0000-4000-8000-000000000021','example-org','finished',40,45000)")
c.execute("INSERT OR REPLACE INTO threads(thread_id,account,state,nmsgs,export_ms) VALUES('T-00000000-0000-4000-8000-000000000022','example-org','finished',40,3000)")
check("is_giant: many messages", aw.is_giant("T-00000000-0000-4000-8000-000000000020")); check("is_giant: slow last export", aw.is_giant("T-00000000-0000-4000-8000-000000000021"))
check("is_giant: small+fast -> normal lane", not aw.is_giant("T-00000000-0000-4000-8000-000000000022")); check("is_giant: unknown thread -> normal lane", not aw.is_giant("T-00000000-0000-4000-8000-000000000099"))
os.environ.pop("AMP_API_KEY_EXAMPLE_ORG", None)
check("giant_lock auto + device-login -> keeps the account lock", aw.giant_lock("example-org") is True)
os.environ["AMP_API_KEY_EXAMPLE_ORG"] = "test-key-" + "x" * 24     # synthetic; never a real key
check("giant_lock auto + api-key -> no lock (keys do not rotate)", aw.giant_lock("example-org") is False)
set_cfg(giant_lock="always"); check("giant_lock=always", aw.giant_lock("example-org") is True)
set_cfg(giant_lock="never"); os.environ.pop("AMP_API_KEY_EXAMPLE_ORG", None); check("giant_lock=never", aw.giant_lock("example-org") is False)
set_cfg(giant_lock="auto")
# timeout on the normal lane -> marked slow -> retried on the giant lane with the long timeout
def timeout_snapshot(acct, tid, timeout=90, lock=True):
    EXPORTS.append((tid, timeout, lock)); return {"error": "timeout", "auth": False}
EXPORTS.clear(); aw.snapshot = timeout_snapshot
c.execute("INSERT OR REPLACE INTO threads(thread_id,account,state,nmsgs) VALUES('T-00000000-0000-4000-8000-000000000030','example-org','finished',100)")
real_clock(); aw.evaluate("example-org", "T-00000000-0000-4000-8000-000000000030", "reconcile")
check("normal-lane export used the 90 s timeout", EXPORTS[-1][1] == 90, EXPORTS)
aw.db().execute("UPDATE threads SET export_ms=90000 WHERE thread_id='T-00000000-0000-4000-8000-000000000030'")   # (stub returns instantly; real timeouts take 90 s)
check("a timed-out thread is routed to the giant lane next time", aw.is_giant("T-00000000-0000-4000-8000-000000000030"))
aw.EXPORT_GATE.clear(); aw.PENDING_EVAL.clear(); aw.evaluate("example-org", "T-00000000-0000-4000-8000-000000000030", "reconcile")
check("giant-lane retry uses giant_export_timeout_s (240 s)", EXPORTS[-1][1] == 240, EXPORTS)
# timeout marks export_ms on the row
c.execute("UPDATE threads SET export_ms=NULL WHERE thread_id='T-00000000-0000-4000-8000-000000000030'"); aw.EXPORT_GATE.clear(); aw.PENDING_EVAL.clear()
def slow_timeout(acct, tid, timeout=90, lock=True): time.sleep(0.2); return {"error": "timeout", "auth": False}
aw.snapshot = slow_timeout; set_cfg(giant_ms=100); aw.evaluate("example-org", "T-00000000-0000-4000-8000-000000000030", "reconcile")
check("timeout records export_ms on the thread", (c.execute("SELECT export_ms FROM threads WHERE thread_id='T-00000000-0000-4000-8000-000000000030'").fetchone()["export_ms"] or 0) >= 150)
set_cfg(giant_ms=30000)

# live pool with the fake amp: a slow giant export must not block normal exports on the same account (API-key auth)
aw.snapshot = REAL_SNAPSHOT
os.environ["AMP_API_KEY_EXAMPLE_ORG"] = "test-key-" + "x" * 24
for n_ in os.listdir(FAKE):
    if n_.startswith("slow-") or n_ == "calls.jsonl": os.remove(os.path.join(FAKE, n_))
open(os.path.join(FAKE, "slow-T-00000000-0000-4000-8000-000000000020"), "w").write("3")
for tid in ("T-00000000-0000-4000-8000-000000000022", "T-00000000-0000-4000-8000-000000000023", "T-00000000-0000-4000-8000-000000000024"): open(os.path.join(FAKE, "slow-" + tid), "w").write("0.2")
c.execute("INSERT OR REPLACE INTO threads(thread_id,account,state,nmsgs,export_ms) VALUES('T-00000000-0000-4000-8000-000000000023','example-org','finished',40,3000)")
c.execute("INSERT OR REPLACE INTO threads(thread_id,account,state,nmsgs,export_ms) VALUES('T-00000000-0000-4000-8000-000000000024','example-org','finished',40,3000)")
reset_gate(); stop = threading.Event(); aw.start_export_pool(stop)
check("pool has a giant worker + bounded giant queue per account", set(aw.POOL["giant"]) == set(aw.load_cfg()["accounts"]) and
      all(q.maxsize == aw.load_cfg()["giant_queue_max"] for q in aw.POOL["giant"].values()) and any(t.name == "giant-example-org" for t in aw.POOL["threads"]))
ts = time.time(); jg = aw.evaluate("example-org", "T-00000000-0000-4000-8000-000000000020", "reconcile")
check("evaluate() returns at once while a giant export runs (caller/tick never blocks)", time.time() - ts < 0.5 and jg.giant, time.time() - ts)
time.sleep(0.3)
dup = aw.evaluate("example-org", "T-00000000-0000-4000-8000-000000000020", "stream")
check("one in-flight read per thread: a 2nd trigger for the giant coalesces", dup.res == "coalesced" and "T-00000000-0000-4000-8000-000000000020" in aw.PENDING_EVAL)
ts = time.time(); jobs = [aw.evaluate("example-org", t_, "reconcile") for t_ in ("T-00000000-0000-4000-8000-000000000022", "T-00000000-0000-4000-8000-000000000023", "T-00000000-0000-4000-8000-000000000024")]
rs = [j.wait(10) for j in jobs]; took = time.time() - ts
check("3 normal exports on the SAME account finish while the 3 s giant is still running", rs == ["ok"] * 3 and took < 2.5 and not jg.ev.is_set(), (rs, round(took, 2)))
check("giant finishes ok on its own lane", jg.wait(10) == "ok")
cs = fake_calls()
check("giant ran without the account lock under API-key auth (overlap seen only with the giant)", any(x["ev"] == "OVERLAP" for x in cs))
lg = [r for r in records() if r["event"] == "export" and r.get("thread") == "T-00000000-0000-4000-8000-000000000020"]
check("export log carries lane=giant", lg and lg[-1].get("lane") == "giant", lg[-1:] )
ps = aw.pool_stats(); check("pool_stats reports giant lane", "giant_inflight" in ps and "giant_queued" in ps, ps)
# bounded: giant_queue_max=1 -> 1 running + 1 queued + the rest coalesce into PENDING_EVAL (not lost, no pile-up)
stop.set(); time.sleep(1.2); reset_gate(); set_cfg(giant_queue_max=1); stop = threading.Event(); aw.start_export_pool(stop)
gs = [f"T-00000000-0000-4000-8000-0000000000{40 + i:02d}" for i in range(4)]
for g_ in gs:
    c.execute("INSERT OR REPLACE INTO threads(thread_id,account,state,nmsgs,export_ms) VALUES(?,?,?,?,?)", (g_, "example-org", "finished", 9000, 60000))
    open(os.path.join(FAKE, "slow-" + g_), "w").write("1")
js = [aw.evaluate("example-org", g_, "reconcile") for g_ in gs]
time.sleep(0.1)
full = [j.res for j in js if j.res == "queue_full"]
check("giant queue is bounded: overflow -> queue_full, parked in PENDING_EVAL (retried by the tick)", len(full) >= 2 and all(g_ in aw.PENDING_EVAL for g_, j in zip(gs, js) if j.res == "queue_full"), ([j.res for j in js], list(aw.PENDING_EVAL)))
for j in js:
    if j.res != "queue_full": j.wait(10)
stop.set(); time.sleep(1.2); set_cfg(giant_queue_max=4); aw.POOL = None; os.environ.pop("AMP_API_KEY_EXAMPLE_ORG", None)
check("no Amp start/continue/other calls from any path in this test", not any(x["ev"] == "UNEXPECTED" for x in fake_calls()))
check("real .amp / keys untouched", real_untouched())

shutil.rmtree(TMP, ignore_errors=True)
print(f"\n{'ALL PASSED' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
