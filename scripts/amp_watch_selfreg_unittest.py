#!/usr/bin/env python3
"""Offline tests for example-org self-registration (Nov 24, Owner): start/continue --reason self-registers a non-allowlisted example-org thread
(allowlist note, append-only log, ONE batched FYI wake to Owner only), refusal text, --dry-run, --by roster check, allowlist edit guard,
other accounts' rules unchanged, HOLD. amp() is stubbed: no Amp calls, no real wakes, temp state dir. Run: python3 amp_watch_selfreg_unittest.py (exit 0 = pass)."""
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
# NOTE: the LIVE daemon legitimately rewrites secrets.json/cli.log in the real .amp (token rotation) while tests run, so mtimes cannot be compared;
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
for _a in ("example-bot", "example-org", "example-workspace"): os.makedirs(os.path.join(TMP, ".amp", _a, "data", "amp"), mode=0o700)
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
json.dump(generic_config(
    batch_window_s=0,
    min_wake_gap_s=0,
    flap_gap_s=0,
    bot_logins={
        "example-bot": "example-org",
        "example-bot-2": "example-workspace",
        "example-bot-3": "example-bot-3",
        "owner": "owner",
    },
    permissions=[
        {"bot": "example-bot", "accounts": ["example-org"], "mode": "allowlist"},
        {"bot": "example-bot-3", "accounts": ["example-bot-3"], "mode": "owner_ok_only"},
        {"bot": "owner", "accounts": ["owner"], "mode": "allow"},
    ],
    selfreg_accounts=["example-org", "example-bot-3"],
), open(os.path.join(TMP, "config.json"), "w"))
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


AMPCALLS = []
NEWTID = {"n": 0}
def fake_amp(acct, args, **kw):
    AMPCALLS.append((acct, list(args)))
    if args[:1] == ["-ox"]:
        NEWTID["n"] += 1; tid = f"T-00000000-0000-4000-8000-0000000000{90 + NEWTID['n']:02d}"; snap(tid, state="working", title="new " + tid[-4:])
        return 0, f"https://ampcode.com/threads/{tid}\n", ""
    if args[:2] == ["threads", "share"]:
        return 0, "Set visibility to workspace\n", ""
    if args[:2] == ["threads", "export"]:
        tid = args[2] if len(args) > 2 else ""
        return 0, json.dumps({"id": tid, "meta": {"visibility": "workspace"}}), ""
    if args[:2] == ["threads", "continue"]: return 0, "ok", ""
    return 1, "", "unexpected"
aw.amp = fake_amp
def cli(fn, **kw):
    out, err = io.StringIO(), io.StringIO(); code = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try: fn(argparse.Namespace(**kw))
        except SystemExit as e: code = e.code if isinstance(e.code, int) else 1
    return code, out.getvalue(), err.getvalue()
PF = os.path.join(TMP, "prompt.txt"); open(PF, "w").write("Please continue the investigation.")
def cont(tid, by, account="example-org", reason=None, dry=False):
    return cli(aw.cmd_continue, by=by, thread=tid, prompt=None, prompt_file=PF, lane=None, owner_ok=None, local=False, note=None, account=account, reason=reason, dry_run=dry, queue=True)
def start(by, account="example-org", reason=None, title="plain work", lane=None, dry=False, owner_ok=None):
    return cli(aw.cmd_start, by=by, account=account, prompt=None, prompt_file=PF, title=title, lane=lane, owner_ok=owner_ok, local=False, note=None, reason=reason,
               dry_run=dry, mode=None, model=None, effort=None, project=None, orb_provider=None, dir=None, label=None)
def al(): return aw.al_load()
def selfreg_lines():
    try: return [json.loads(l) for l in open(os.path.join(TMP, "self-registrations.jsonl"))]
    except OSError: return []
def amp_writes(): return [c for c in AMPCALLS if c[1][:1] == ["-ox"] or c[1][:2] == ["threads", "continue"]]

aw.jsave(aw.p("allowlist.json"), {"note": "fixture allowlist for offline tests",
    "lanes": [{"name": "fixture-lane", "keywords": ["fixture-keyword"]}], "thread_ids": []})
t0 = dt.datetime(2026, 11, 24, 14, 0, 0, tzinfo=aw.UTC).timestamp(); set_clock(t0)
X, Y, Z = (f"T-00000000-0000-4000-8000-0000000000{i:02d}" for i in range(3))
REASON = "Follow-up on the quarterly compliance report: check dormant accounts"
calls0 = fake_calls_n()

# ---------------------------------------------------------------- 1. refusal without --reason: exact rerun line, no ssh suggestion, nothing written
snap(X, state="finished", title="[Security] payout recon")
code, out, err = cont(X, "example-bot")
check("continue w/o reason: refused (exit 3)", code == 3, (code, err))
check("refusal tells the exact rerun with --reason", "--reason" in err and f"continue --by 'example-bot' --thread {X}" in err and "rerun the same command" in err, err)
check("refusal never suggests ssh and forbids editing allowlist.json", "ssh" not in err and "Do not edit allowlist.json" in err, err)
check("refused: no Amp write, allowlist unchanged, no log, no outbox", not amp_writes() and X not in al()["thread_ids"] and not selfreg_lines() and not rows("selfreg"))

# ---------------------------------------------------------------- 2. too-short reason, unregistered --by, wrong account
code, _, err = cont(X, "example-bot", reason="because")
check("too-short reason refused", code == 3 and "too short" in err, err)
code, _, err = cont(X, "unknown-bot", reason=REASON)
check("--by not in roster cannot self-register", code == 3 and "no matching permission" in err, err)
code, _, err = cont(X, "example-bot", account="example-workspace", reason=REASON)
check("example-org bot on another account still refused even with a reason", code == 3 and "only use the example-org account" in err, err)
check("still nothing written", not amp_writes() and X not in al()["thread_ids"] and not selfreg_lines() and not rows("selfreg"))

# ---------------------------------------------------------------- 3. --dry-run: allowed, says it would self-register, writes nothing
code, out, err = cont(X, "example-bot", reason=REASON, dry=True)
check("continue --dry-run: allowed + would self-register", code == 0 and "DRY RUN continue" in out and "Would self-register" in out, (code, out, err))
code, out, err = start("example-bot", reason=REASON, dry=True)
check("start --dry-run: allowed + would self-register, no thread", code == 0 and "DRY RUN start" in out and "Would self-register" in out, (code, out, err))
check("dry runs: no Amp write, no allowlist/log/outbox change", not amp_writes() and X not in al()["thread_ids"] and not selfreg_lines() and not rows("selfreg"))

# ---------------------------------------------------------------- 4. continue --reason: self-register THEN continue
code, out, err = cont(X, "example-bot", reason=REASON)
check("continue --reason: proceeds", code == 0 and "continued" in out, (code, out, err))
check("Amp continue called once for that thread", [c for c in amp_writes() if X in c[1]] and len(amp_writes()) == 1, AMPCALLS)
note = al().get("thread_notes", {}).get(X, "")
check("allowlisted with note: self-registered, bot, UTC time, reason", X in al()["thread_ids"] and note.startswith("self-registered by example-bot 2026-11-24 14:00 (continue)") and REASON in note, note)
L = selfreg_lines()
check("one append-only log line with bot/thread/reason/agent", len(L) == 1 and L[0]["thread"] == X and L[0]["by"] == "example-bot" and L[0]["reason"] == REASON
      and L[0]["agent"] == "00000000-0000-4000-8000-000000000001" and L[0]["action"] == "continue", L)
r = rows("selfreg")
check("one FYI outbox row, for Owner only", len(r) == 1 and r[0]["bot"] == "owner" and r[0]["status"] == "pending" and "FYI, not a decision" in r[0]["line"], [dict(x) for x in r])
check("registering bot is subscribed (normal follow) but gets no selfreg item", aw.db().execute("SELECT 1 FROM subs WHERE thread_id=? AND bot=?", (X, "example-bot")).fetchone()
      and not rows("selfreg", "example-bot"))

# ---------------------------------------------------------------- 5. later continue: already allowlisted, no reason needed, no new registration
code, out, err = cont(X, "example-bot")
check("second continue w/o reason allowed (now on the list), no new log/FYI", code == 0 and len(selfreg_lines()) == 1 and len(rows("selfreg")) == 1, (code, err))
check("re-registering same thread+bot is deduped (no 2nd FYI)", aw.selfreg_heads_up(X, "example-bot", "example-org", REASON) == "skip:dup")

# ---------------------------------------------------------------- 6. start: refused w/o reason; self-registers with reason; lane match unchanged
code, _, err = start("example-bot", title="cash position check")
check("start w/o reason and no lane: refused with the rerun hint", code == 3 and "start --by 'example-bot' --account example-org" in err and "--reason" in err, err)
n_before = len(amp_writes())
code, out, err = start("example-bot", reason="Weekly cash position check for Owner's Friday review", title="cash position check")
tid_new = f"T-00000000-0000-4000-8000-0000000000{90 + NEWTID['n']:02d}"
check("start --reason: thread started + self-registered after start", code == 0 and len(amp_writes()) == n_before + 1 and tid_new in al()["thread_ids"]
      and al()["thread_notes"][tid_new].startswith("self-registered by example-bot") and "(start)" in al()["thread_notes"][tid_new], (code, out, err))
check("start registration logged + FYI to Owner", len(selfreg_lines()) == 2 and selfreg_lines()[1]["thread"] == tid_new and len(rows("selfreg", "owner")) == 2)
code, out, err = start("example-bot", title="fixture-keyword follow-up", lane=None)
tid_lane = f"T-00000000-0000-4000-8000-0000000000{90 + NEWTID['n']:02d}"
check("lane-matched start: no reason needed, no self-registration, auto-added with a lane note", code == 0 and tid_lane in al()["thread_ids"]
      and "auto-added on start" in al()["thread_notes"][tid_lane] and len(selfreg_lines()) == 2, (code, err, al()))
check("start sets workspace visibility and verifies it",
      any(c[1][:2] == ["threads", "share"] and "--visibility" in c[1] and "workspace" in c[1] for c in AMPCALLS)
      and any(c[1][:2] == ["threads", "export"] for c in AMPCALLS)
      and "visibility: workspace (verified)" in out, (out, AMPCALLS[-8:]))

# ---------------------------------------------------------------- 7. dispatch: ONE batched FYI wake to Owner, nobody else
nw = len(WAKES); dispatch()
bw = [p for b, p in WAKES[nw:] if b == "owner"]
check("two registrations -> exactly one Owner wake", len(bw) == 1 and bw[0]["count"] == 2, [(b, p.get("count")) for b, p in WAKES[nw:]])
check("no selfreg wake to the registering bots", not any(b in ("example-bot", "example-bot") and any(i["kind"] == "selfreg" for i in p["items"]) for b, p in WAKES[nw:]))
pr = bw[0]["prompt"] if bw else ""
check("wake says FYI only, not a decision; names both threads; no continue instructions", "SELF-REGISTERED - FYI ONLY" in pr and "not a decision" in pr and X in pr and tid_new in pr
      and "Continue it (rules enforced)" not in pr and "amp_watch.py selfreg" in pr, pr[:900])
check("payload items: fyi true, must_act false", bw and all(i["fyi"] and not i["must_act"] for i in bw[0]["items"]))

# ---------------------------------------------------------------- 8. HOLD: FYI queued, sent once on release
run_cli(aw.cmd_hold, reason="usage 90% test"); nw = len(WAKES)
code, _, _ = cont(Y, "example-bot", reason="AMLA quarterly report evidence gathering") if snap(Y, title="AMLA q4") else (1, "", "")
dispatch()
check("HOLD: selfreg still recorded, FYI held", code == 0 and Y in al()["thread_ids"] and len(WAKES) == nw and rows("selfreg", "owner", Y)[0]["status"] == "pending")
run_cli(aw.cmd_release); dispatch()
check("release: FYI delivered once to Owner", sum(1 for b, p in WAKES[nw:] if b == "owner" and any(i["thread"] == Y for i in p["items"])) == 1)

# ---------------------------------------------------------------- 9. other accounts' rules unchanged
snap(Z, title="example-bot thing")
code, _, err = cont(Z, "example-bot-3", account="example-bot-3", reason="I really want to continue this one")
check("example-bot-3: --reason does not replace --owner-ok", code == 3 and "Owner approval required" in err, err)
code, _, err = cont(Z, "example-bot-2", account="example-org", reason="cross-lane look at the example-org thread")
check("example-bot-2 on example-org still refused", code == 3 and "only use the example-workspace account" in err, err)
code, _, err = cont(Z, "example-bot-3", account="example-org", reason="cross-lane look at the example-org thread")
check("mapped bot on the wrong account is refused", code == 3 and "may only use the example-bot-3 account" in err and Z not in al()["thread_ids"], err)
code, _, err = cont(Z, "owner", account="example-org")
check("owner has no cross-account bypass", code == 3 and "may only use the owner account" in err and Z not in al()["thread_ids"] and len(selfreg_lines()) == 3, err)

# ---------------------------------------------------------------- 10. allowlist edits: Owner/Owner only; show open
for subc, kw in (("add-lane", dict(name="sneaky lane", keyword=["takeover"])), ("remove-lane", dict(name="fixture-lane")),
                 ("remove-thread", dict(arg=X)), ("add-thread", dict(arg=Z))):
    base = dict(sub=subc, arg=None, name=None, keyword=None, lane=None, note=None, by="example-bot"); base.update(kw)
    code, _, err = cli(aw.cmd_allowlist, **base)
    check(f"bot cannot run allowlist {subc}", code == 3 and "configured administrator" in err, err)
code, _, err = cli(aw.cmd_allowlist, sub="add-lane", arg=None, name="x lane", keyword=["x"], lane=None, note=None)
check("allowlist change without --by refused", code == 3, err)
check("nothing changed by those attempts", X in al()["thread_ids"] and Z not in al()["thread_ids"] and not any(l["name"] in ("sneaky lane", "x lane") for l in al()["lanes"]))
code, out, _ = cli(aw.cmd_allowlist, sub="show", arg=None, name=None, keyword=None, lane=None, note=None)
check("allowlist show open to everyone", code == 0 and X in out)
code, _, _ = cli(aw.cmd_allowlist, sub="remove-thread", arg=X, name=None, keyword=None, lane=None, note=None, by="owner")
check("Owner can remove a self-registered thread", code == 0 and X not in al()["thread_ids"])
code, _, _ = cli(aw.cmd_allowlist, sub="add-thread", arg=X, name=None, keyword=None, lane=None, note="Approved by Owner", by="owner")
check("Owner can add", code == 0 and X in al()["thread_ids"])

# ---------------------------------------------------------------- 11. selfreg listing (read-only)
code, out, _ = cli(aw.cmd_selfreg, since="24h", json=True)
check("selfreg --json lists the 3 registrations", code == 0 and len(json.loads(out)) == 3)
code, out, _ = cli(aw.cmd_selfreg, since="24h", json=False)
check("selfreg text names bot + reason", "example-bot" in out and "Weekly cash position" in out, out)

check("wakes only went to the stubbed transport, selfreg items only to Owner",
      all(b == "owner" for b, p in WAKES if any(i["kind"] == "selfreg" for i in p["items"])))
check("no real amp binary call", fake_calls_n() == calls0)
check("real .amp / keys untouched", real_untouched())
real_clock()
shutil.rmtree(TMP, ignore_errors=True)
print(f"\n{'ALL PASSED' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
