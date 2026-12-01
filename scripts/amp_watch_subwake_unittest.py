#!/usr/bin/env python3
"""Offline tests for amp_watch late-subscribe wakes (Nov 24): subscribing to an ALREADY finished/errored/waiting thread queues one immediate
must-act wake (dedupe vs stall scan, HOLD, start/continue excluded), plus allowlist --note / remove. No Amp calls, no real wakes, temp state dir. Run: python3 amp_watch_subwake_unittest.py (exit 0 = pass)."""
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

import time
json.dump(generic_config(batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0), open(os.path.join(TMP, "config.json"), "w"))
WAKES = []
aw.transport_send = lambda cfg, bot, payload: (WAKES.append((bot, payload)) or aw.inbox_write(bot, payload) or (True, True, "stub", "http 200"))   # never contacts a webhook
SN = {}
def snap(tid, state="finished", mid="M-1", mins_ago=2, archived=False, title=None, text="Most likely OTP source was v1 GET /users."):
    SN[tid] = {"tid": tid, "title": title or "thread " + tid[-4:], "state": state, "raw_state": "idle", "msg_id": mid, "stype": None, "stop": None,
               "activity": dt.datetime.fromtimestamp(aw.now_ts() - mins_ago * 60, aw.UTC).isoformat(), "nmsgs": 49, "text": text,
               "status_msg": "", "executor": "x", "archived": archived}
    return SN[tid]
aw.snapshot = lambda acct, tid, **kw: dict(SN[tid])
def fake_calls_n():
    try: return sum(1 for _ in open(os.path.join(FAKE, "calls.jsonl")))
    except OSError: return 0
def run_cli(fn, **kw):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf): fn(argparse.Namespace(**kw))
    return buf.getvalue()
def sub(tid, by, **kw):
    base = dict(thread=tid, by=by, account="example-org", once=False, note=None, goal=None, stall_minutes=None); base.update(kw)
    return run_cli(aw.cmd_subscribe, **base)
def rows(kind, bot=None, tid=None):
    q = "SELECT o.*, e.kind, e.line FROM outbox o JOIN events e ON e.id=o.event_id WHERE e.kind=?" + (" AND o.bot=?" if bot else "") + (" AND o.thread_id=?" if tid else "")
    return aw.db().execute(q, tuple(x for x in (kind, bot, tid) if x)).fetchall()
def dispatch():
    aw.db().execute("UPDATE bot_state SET next_try=0, last_wake_ts=0"); return aw.dispatch_once()
def fresh_eval(): aw.db().execute("UPDATE threads SET last_eval_at=?", (aw.now_ts(),))

t0 = dt.datetime(2026, 11, 24, 12, 3, 6, tzinfo=aw.UTC).timestamp(); set_clock(t0)
A, B, C, D, E, F, G = (f"T-00000000-0000-4000-8000-0000000000{i:02d}" for i in range(7))
calls0 = fake_calls_n()

# ---------------------------------------------------------------- 1. the Nov 24 case: finished 2 s before subscribe -> immediate must-act wake
snap(A, state="finished", mid="M-0352", mins_ago=2 / 60, title="[Security] Nov 24 owner@ OTP login takeover")
out = sub(A, "example-bot-3", goal="attack vector confirmed + fix PR opened", stall_minutes=15)
check("subscribe text: tells the bot to read it now and act", "ALREADY FINISHED BEFORE YOU SUBSCRIBED" in out and "READ IT NOW" in out and "ACT IN THIS TURN" in out
      and "must-act wake for it is also queued" in out and "you'll hear about the NEXT change" not in out, out)
r = rows("already", "example-bot-3", A)
check("one 'already' outbox row, pending, for the subscriber only", len(r) == 1 and r[0]["status"] == "pending" and len(rows("already")) == 1, [dict(x) for x in r])
st = aw.db().execute("SELECT * FROM stalls WHERE thread_id=? AND bot=?", (A, "example-bot-3")).fetchall()
check("recorded as this episode's first stall notification", len(st) == 1 and st[0]["notify_count"] == 1 and st[0]["resolved_ts"] is None and st[0]["last_event_id"] == r[0]["event_id"])
nw = len(WAKES); dispatch()
w = [p for b, p in WAKES[nw:] if b == "example-bot-3"]
check("dispatched through the normal outbox: one wake to the subscriber", len(w) == 1 and len(WAKES) == nw + 1)
p = w[0] if w else {}
check("wake text: tag + 'before you subscribed' + read and act now + resolve paths", "ALREADY DONE BEFORE YOU SUBSCRIBED - READ AND ACT NOW" in p.get("prompt", "")
      and "BEFORE you subscribed" in p.get("prompt", "") and "Read it now and act" in p.get("prompt", "") and "amp_watch.py resolve" in p.get("prompt", "")
      and "goal: attack vector confirmed" in p.get("prompt", ""), p.get("prompt", "")[:600])
check("payload item kind 'already', must_act true", p.get("items") and p["items"][0]["kind"] == "already" and p["items"][0]["must_act"] is True)

# ---------------------------------------------------------------- 2. dedupe: resubscribe, and the stall scan at the threshold
out = sub(A, "example-bot-3")
check("resubscribe: no second wake (already notified for this episode)", len(rows("already", tid=A)) == 1 and "also queued" not in out, out)
set_clock(t0 + 16 * 60); fresh_eval(); acts = aw.stall_scan()
check("stall scan at threshold does NOT double-fire", not rows("stalled", tid=A) and not any(a[1] == A and a[2] in ("notify", "renotify") for a in acts), acts)
set_clock(t0 + 125 * 60); fresh_eval(); acts = aw.stall_scan()
sr = rows("stalled", "example-bot-3", A)
check("unresolved: re-notified after stall_renotify_min as reminder #2", len(sr) == 1 and "reminder #2" in sr[0]["line"], [dict(x) for x in sr])
dispatch()

# ---------------------------------------------------------------- 3. not idle / too old / excluded paths
set_clock(t0 + 200 * 60)
snap(B, state="working", mins_ago=1); out = sub(B, "example-bot-3")
check("working thread: no immediate wake, no 'ALREADY' text", not rows("already", tid=B) and "ALREADY" not in out, out)
snap(C, state="finished", mins_ago=25); out = sub(C, "Owner")
check("idle past its threshold: no 'already' row; text says a STALLED wake follows", not rows("already", tid=C) and "STALLED must-act wake follows" in out, out)
acts = aw.stall_scan()
check("... and the stall scan fires exactly one STALLED item", len(rows("stalled", "Owner", C)) == 1, acts)
snap(D, state="errored", mins_ago=3); out = sub(D, "Owner", once=True)
check("--once follow: no immediate wake", not rows("already", tid=D))
snap(E, state="finished", mins_ago=1)
buf = io.StringIO()
with contextlib.redirect_stdout(buf): aw.subscribe_after(E, "example-org", "example-bot-3", "continued by example-bot-3")
check("start/continue re-subscribe (subscribe_after): never wakes on the old finished turn", not rows("already", tid=E), buf.getvalue())
snap(F, state="waiting", mins_ago=1)
json.dump(generic_config(batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0, subscribe_wake_enabled=False), open(os.path.join(TMP, "config.json"), "w"))
out = sub(F, "Owner")
check("subscribe_wake_enabled=false: no immediate wake; text still says read it now", not rows("already", tid=F) and "READ IT NOW" in out, out)
json.dump(generic_config(batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0), open(os.path.join(TMP, "config.json"), "w"))

# ---------------------------------------------------------------- 4. already got the normal finish wake for this episode -> no repeat
snap(G, state="working", mins_ago=0); sub(G, "example-bot-2", account="example-workspace")
set_clock(aw.now_ts() + 60); s = snap(G, state="finished", mid="M-g", mins_ago=0); aw.upsert_thread("example-workspace", s, working=False)
aw.emit_event("finished", s, "example-workspace", "stream"); dispatch()
check("normal finish wake delivered", any(b == "example-bot-2" for b, _ in WAKES))
out = sub(G, "example-bot-2", account="example-workspace")
check("resubscribe after the normal wake: no 'already' repeat", not rows("already", tid=G), out)

# ---------------------------------------------------------------- 5. HOLD (usage guard) holds it; release delivers once; resolve cancels
set_clock(aw.now_ts() + 3600)
H = "T-00000000-0000-4000-8000-000000000010"; snap(H, state="finished", mins_ago=1)
run_cli(aw.cmd_hold, reason="usage 90% test"); nw = len(WAKES)
sub(H, "example-bot-3"); dispatch()
check("HOLD: queued but not sent", len(WAKES) == nw and rows("already", "example-bot-3", H)[0]["status"] == "pending")
run_cli(aw.cmd_release); dispatch()
check("release: delivered once", sum(1 for b, _ in WAKES[nw:] if b == "example-bot-3") == 1 and rows("already", "example-bot-3", H)[0]["status"] == "delivered")
I = "T-00000000-0000-4000-8000-000000000011"; snap(I, state="finished", mins_ago=1)
run_cli(aw.cmd_hold, reason="usage 90% test"); sub(I, "example-bot-3")
run_cli(aw.cmd_resolve, thread=I, by="example-bot-3", as_="blocker", text="needs Owner")
check("resolve cancels an undelivered 'already' item", rows("already", "example-bot-3", I)[0]["status"] == "cancelled")
run_cli(aw.cmd_release); dispatch()

# ---------------------------------------------------------------- 6. allowlist: add-thread --note (idempotent), remove-thread, remove-lane
J = "T-00000000-0000-4000-8000-000000000012"
run_cli(aw.cmd_allowlist, sub="add-lane", arg=None, name="hand lane", keyword=["x"], lane=None, note=None, by="Owner")
run_cli(aw.cmd_allowlist, sub="add-thread", arg=J, name=None, keyword=None, lane=None, note=None, by="Owner")
run_cli(aw.cmd_allowlist, sub="add-thread", arg=A, name=None, keyword=None, lane=None, note="Approved by Owner test", by="Owner")
run_cli(aw.cmd_allowlist, sub="add-thread", arg=A, name=None, keyword=None, lane=None, note="Approved by Owner test", by="Owner")
run_cli(aw.cmd_allowlist, sub="remove-thread", arg=J, name=None, keyword=None, lane=None, note=None, by="Owner")
run_cli(aw.cmd_allowlist, sub="remove-lane", arg=None, name="hand lane", keyword=None, lane=None, note=None, by="Owner")
al = aw.al_load()
check("allowlist: note kept, no duplicate id, removals applied", al["thread_ids"].count(A) == 1 and J not in al["thread_ids"]
      and al.get("thread_notes", {}).get(A) == "Approved by Owner test" and not any(l["name"] == "hand lane" for l in al["lanes"]), al)

check("wakes only went to the stubbed transport", {b for b, _ in WAKES} <= {"example-bot-3", "Owner", "example-bot-2", "example-bot-3"})
check("no Amp call from any subscribe-wake path", fake_calls_n() == calls0)
check("real .amp / keys untouched", real_untouched())
real_clock()
shutil.rmtree(TMP, ignore_errors=True)
print(f"\n{'ALL PASSED' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
