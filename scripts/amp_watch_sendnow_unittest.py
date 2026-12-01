#!/usr/bin/env python3
# Offline tests for `continue --now` (send-now / steer), Nov 24 2026. Fake amp binary + stubbed export; never calls real Amp.
"""(prelude copied from selfreg test) Offline tests for example-org self-registration (Nov 24, Owner): start/continue --reason self-registers a non-allowlisted example-org thread
(allowlist note, append-only log, ONE batched FYI wake to Owner only), refusal text, --dry-run, --by roster check, allowlist edit guard,
other accounts' rules unchanged, HOLD. amp() is stubbed: no Amp calls, no real wakes, temp state dir. Run: python3 amp_watch_selfreg_unittest.py (exit 0 = pass)."""
import argparse, atexit, contextlib, datetime as dt, io, json, os, shutil, sys, tempfile, time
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
open(os.environ["AMP_BIN"], "w").write("""#!/usr/bin/env python3
# FAKE amp for send-now tests: records argv/cwd/env flags; emulates the send-now plugin by reading AMP_SENDNOW_REQ.
import os, sys, time, json
T = os.environ["FAKE_AMP_DIR"]; a = sys.argv[1:]
mode = open(os.path.join(T, "PLUGIN_MODE")).read().strip() if os.path.exists(os.path.join(T, "PLUGIN_MODE")) else "ok"
with open(os.path.join(T, "calls.jsonl"), "a") as f:
    f.write(json.dumps({"argv": a, "cwd": os.getcwd(), "has_req": bool(os.environ.get("AMP_SENDNOW_REQ")), "stdin_tty": sys.stdin.isatty()}) + "\\n")
if a[:2] == ["threads", "continue"] and os.environ.get("AMP_SENDNOW_REQ"):
    req = json.load(open(os.environ["AMP_SENDNOW_REQ"]))
    if mode == "never": sys.exit(1)                      # plugin never loads / session never starts
    if mode == "hang":                                   # append started, never finishes
        open(req["out"], "w").write(json.dumps({"phase": "appending"})); time.sleep(60); sys.exit(0)
    res = {"thread": req["thread"], "phase": "done", "ok": mode == "ok"}
    if mode != "ok": res["error"] = "boom"
    open(os.path.join(T, "steered.txt"), "w").write(req["text"])
    open(req["out"], "w").write(json.dumps(res))
    sys.stdout.write("\x1b[6n"); sys.stdout.flush()      # like the real TUI: asks for the cursor position
    time.sleep(60)                                       # interactive view stays open until Ctrl+C / killed
    sys.exit(0)
print("[]")
""")
os.chmod(os.environ["AMP_BIN"], 0o755)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import amp_watch as aw
assert aw.AMP_BIN.startswith(TMP) and aw.AMP_CRED_ROOT.startswith(TMP), "refusing to run against real amp/creds"

FAILS = []
def check(name, cond, extra=""):
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(extra)) if (extra and not cond) else ""))
    if not cond: FAILS.append(name)

json.dump(generic_config(batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0, send_now_timeout_s=4,
            bot_logins={"owner": "example-org", "example-bot-3": "example-org"},
            selfreg_accounts=["example-org"],
            permissions=[
                {"bot": "owner", "accounts": ["example-org"], "mode": "allow"},
                {"bot": "example-bot-3", "accounts": ["example-org"], "mode": "allowlist"},
            ]), open(os.path.join(TMP, "config.json"), "w"))
def set_cfg(**kw):
    c = json.load(open(os.path.join(TMP, "config.json")))
    for k, v in kw.items():
        if k in aw.POLICY_KEYS:
            c.setdefault("policy", {})[k] = v
        else:
            c[k] = v
    json.dump(c, open(os.path.join(TMP, "config.json"), "w"))
aw.transport_send = lambda cfg, bot, payload: (aw.inbox_write(bot, payload) or (True, True, "stub", "http 200"))   # never contacts a webhook
SN = {}
def snap(tid, state="working", executor="sandbox", title=None):
    SN[tid] = {"tid": tid, "title": title or "thread " + tid[-4:], "state": state, "raw_state": "x", "msg_id": "M-1", "stype": None, "stop": None,
               "activity": aw.iso(), "nmsgs": 9, "text": "", "status_msg": "", "executor": executor, "archived": False}
aw.snapshot = lambda acct, tid, **kw: dict(SN[tid])
AMPCALLS = []; EXPORT = {"steer": True, "present": True}
def fake_amp(acct, args, **kw):
    AMPCALLS.append((acct, list(args)))
    if args[:2] == ["threads", "export"]:
        msgs = [{"role": "user", "createdAt": "2020-01-01T00:00:00Z", "content": [{"type": "text", "text": "old"}]}]
        try: txt = open(os.path.join(FAKE, "steered.txt")).read()
        except OSError: txt = None
        if txt and EXPORT["present"]:
            msgs.append({"role": "user", "messageId": 77, "createdAt": dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z"),
                         "meta": ({"steer": True, "sentAt": 1} if EXPORT["steer"] else {"sentAt": 1}), "content": [{"type": "text", "text": txt}]})
        return 0, json.dumps({"messages": msgs}), ""
    if args[:2] == ["threads", "continue"]: return 0, "ok", ""
    return 1, "", "unexpected"
aw.amp = fake_amp
def fake_calls():
    try: return [json.loads(l) for l in open(os.path.join(FAKE, "calls.jsonl"))]
    except OSError: return []
def reset():
    AMPCALLS.clear()
    for f in ("calls.jsonl", "steered.txt", "PLUGIN_MODE"):
        try: os.remove(os.path.join(FAKE, f))
        except OSError: pass
def plugin_mode(m): open(os.path.join(FAKE, "PLUGIN_MODE"), "w").write(m)
def cli(fn, **kw):
    out, err = io.StringIO(), io.StringIO(); code = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try: fn(argparse.Namespace(**kw))
        except SystemExit as e: code = e.code if isinstance(e.code, int) else 1
    return code, out.getvalue(), err.getvalue()
PF = os.path.join(TMP, "prompt.txt"); MSG = "Stop the migration dry-run: use the replica, not primary.\nThen continue."; open(PF, "w").write(MSG)
def cont(tid, by="Owner", account="example-org", reason=None, dry=False, now=True, owner_ok=None, local=False, queue=None):
    return cli(aw.cmd_continue, by=by, thread=tid, prompt=None, prompt_file=PF, lane=None, owner_ok=owner_ok, local=local, note=None, account=account,
               reason=reason, dry_run=dry, steer=now, queue=(not now) if queue is None else queue)
def ox_continues(): return [c for c in AMPCALLS if c[1][:2] == ["threads", "continue"] and ("-ox" in c[1] or "-x" in c[1])]
def events(ev):
    out = []
    for l in open(os.path.join(TMP, "events.jsonl")):
        d = json.loads(l)
        if d.get("event") == ev: out.append(d)
    return out
def sendnow_files(): return sorted(os.listdir(os.path.join(TMP, "sendnow"))) if os.path.isdir(os.path.join(TMP, "sendnow")) else []
A, B, C, D, E = (f"T-00000000-0000-4000-8000-0000000000{i:02d}" for i in range(5))

# ---- 0. plan logic
check("plan: idle thread -> normal continue", aw.sendnow_plan({"send_now_enabled": True}, {"state": "finished", "executor": "sandbox"})[0] == "idle")
check("plan: busy + disabled -> queued fallback", aw.sendnow_plan({}, {"state": "working", "executor": "sandbox"})[0] == "queued-fallback")
check("plan: busy + enabled + orb -> steer", aw.sendnow_plan({"send_now_enabled": True}, {"state": "working", "executor": "sandbox"})[0] == "steer")
check("plan: busy + enabled + local executor -> queued fallback", aw.sendnow_plan({"send_now_enabled": True}, {"state": "working", "executor": "local"})[0] == "queued-fallback")
check("plan: waiting-on-approval is not mid-turn -> normal continue", aw.sendnow_plan({"send_now_enabled": True}, {"state": "waiting", "executor": "sandbox"})[0] == "idle")

# ---- 1. without --now: unchanged behavior, no send_now marker
reset(); snap(A, state="working")
code, out, err = cont(A, now=False)
check("--queue on a busy thread: plain queued continue, says queued", code == 0 and out.strip().endswith(f"continued {A} on example-org (--queue: queued until the current turn ends); Owner is subscribed") and len(ox_continues()) == 1 and not fake_calls(), (code, out, err))
check("--queue: continue log has send_choice=queue and no send_now marker", events("continue")[-1].get("send_choice") == "queue" and events("continue")[-1].get("send_now") is None)
reset()
code, out, err = cli(aw.cmd_continue, by="Owner", thread=A, prompt=None, prompt_file=PF, lane=None, owner_ok=None, local=False, note=None, account="example-org", reason=None, dry_run=False)
check("neither --queue nor --steer: refused exit 2 with the when-to-use explanation, no Amp call", code == 2 and "--queue" in err and "--steer" in err
      and "can wait" in err and "work in progress" in err and "immediately either way" in err and not ox_continues() and not fake_calls(), (code, err))
code, out, err = cont(A, now=True, queue=True)
check("both --queue and --steer: refused exit 2, no Amp call", code == 2 and "ONE of" in err and not ox_continues() and not fake_calls(), (code, err))
import subprocess as _sp
_env = dict(os.environ)
r = _sp.run([sys.executable, aw.__file__, "continue", "--by", "Owner", "--thread", A, "--prompt", "x"], capture_output=True, text=True, env=_env, timeout=60)
check("CLI: plain continue without a choice exits 2 with explanation", r.returncode == 2 and "--queue" in r.stderr and "--steer" in r.stderr, (r.returncode, r.stderr[-300:]))
r = _sp.run([sys.executable, aw.__file__, "continue", "--by", "Owner", "--thread", A, "--prompt", "x", "--now", "--queue"], capture_output=True, text=True, env=_env, timeout=60)
check("CLI: --now is an alias of --steer (argparse rejects --now with --queue)", r.returncode == 2 and "not allowed with" in r.stderr, r.stderr[-300:])
r = _sp.run([sys.executable, aw.__file__, "continue", "--help"], capture_output=True, text=True, env=_env, timeout=60)
check("CLI help lists --steer/--now and --queue", "--steer" in r.stdout and "--now" in r.stdout and "--queue" in r.stdout)
check("CLI checks made no Amp call", not fake_calls())

# ---- 2. --now on an idle thread: normal continue
reset(); snap(B, state="finished")
code, out, err = cont(B)
check("--steer idle: sent immediately (one -ox), no send-now process", code == 0 and len(ox_continues()) == 1 and not fake_calls() and "sent immediately" in out, (code, out, err))
code, out, err = cont(B, now=False)
check("--queue idle: sent immediately too", code == 0 and "thread idle, sent immediately" in out and len(ox_continues()) == 2, (code, out))
check("--steer idle: logged with marker send_now=idle, send_choice=steer", events("continue")[-2].get("send_now") == "idle" and events("continue")[-2].get("send_choice") == "steer")

# ---- 3. --now busy while disabled (default): queued fallback, clearly said
reset(); snap(A, state="working")
code, out, err = cont(A)
check("--steer busy + disabled: falls back to queue, says so", code == 0 and len(ox_continues()) == 1 and not fake_calls() and "QUEUED (steer fell back to queue)" in out and "not enabled" in out, (code, out, err))
check("--now busy + disabled: marker queued-fallback", events("continue")[-1].get("send_now") == "queued-fallback")

# ---- 4. dry runs write nothing and call nothing
set_cfg(send_now_enabled=True)
reset(); n_ev = len(open(os.path.join(TMP, "events.jsonl")).readlines())
code, out, err = cont(A, dry=True)
check("dry-run --now busy+enabled: says SEND NOW (steer)", code == 0 and "DRY RUN continue" in out and "SEND NOW (steer)" in out, (code, out, err))
snap(B, state="finished"); code, out, err = cont(B, dry=True)
check("dry-run --steer idle: says sent immediately", code == 0 and "send immediately (thread idle)" in out, out)
code, out, err = cont(A, dry=True, now=False)
check("dry-run --queue busy: says queued until turn ends", code == 0 and "--queue: queued until the current turn ends" in out, out)
check("dry runs: no Amp call, no process, nothing logged", not ox_continues() and not fake_calls() and len(open(os.path.join(TMP, "events.jsonl")).readlines()) == n_ev)

# ---- 5. --now busy + enabled: steered via the plugin session, no queued continue
reset(); snap(A, state="working"); EXPORT.update(steer=True, present=True)
code, out, err = cont(A)
fc = fake_calls()
check("steer: SENT NOW, result steered", code == 0 and "SENT NOW" in out and "steered" in out, (code, out, err))
check("steer: exactly one amp session, interactive `threads continue T` (observer), no message argv, no -x/-ox",
      len(fc) == 1 and fc[0]["argv"] == ["threads", "continue", A], fc)
check("steer: the session runs on a pty (interactive view), not a pipe", fc and fc[0]["stdin_tty"] is True, fc)
check("steer: session runs in scripts/amp_sendnow (project plugin dir) with the request env", fc and fc[0]["cwd"] == aw.SENDNOW_DIR and fc[0]["has_req"], fc)
check("steer: plugin got the exact message text", open(os.path.join(FAKE, "steered.txt")).read() == MSG)
check("steer: NO queued -ox/-x continue (no double send)", not ox_continues(), AMPCALLS)
check("steer: request file removed (message text not left on disk)", not [f for f in sendnow_files() if f.startswith(("req-", "out-"))], sendnow_files())
check("steer: logged send_now event + continue marker steer:steered", events("send_now")[-1]["result"] == "steered" and events("continue")[-1]["send_now"] == "steer:steered")
check("steer: caller subscribed", aw.db().execute("SELECT 1 FROM subs WHERE thread_id=? AND bot=?", (A, "Owner")).fetchone() is not None)

# ---- 6. accepted but not in transcript yet -> 'accepted' (still no resend)
reset(); EXPORT.update(present=False)
code, out, err = cont(A)
check("accepted-not-yet-visible: SENT NOW (accepted), no queued resend", code == 0 and "accepted" in out and not ox_continues(), (code, out, err))
EXPORT.update(present=True, steer=False); reset()
code, out, err = cont(A)
check("in transcript without steer flag -> 'delivered', no resend", code == 0 and "delivered" in out and not ox_continues(), (code, out, err))
EXPORT.update(steer=True)

# ---- 7. plugin error -> ambiguous: exit 4, NO automatic resend
reset(); plugin_mode("fail")
code, out, err = cont(A)
check("plugin error: exit 4 + do-not-resend advice, no queued continue", code == 4 and "Do NOT resend" in err and not ox_continues(), (code, out, err))
check("plugin error: logged ambiguous", events("send_now")[-1]["result"] == "ambiguous" and events("continue")[-1]["send_now"] == "ambiguous")

# ---- 8. append started but never finished -> ambiguous after timeout, process killed
reset(); plugin_mode("hang"); t1 = time.time()
code, out, err = cont(A)
check("hang: ambiguous (exit 4) within the timeout, no resend", code == 4 and not ox_continues() and time.time() - t1 < 25, (code, err, time.time() - t1))

# ---- 9. plugin never reached the append -> safe fallback to the normal queued continue
reset(); plugin_mode("never")
code, out, err = cont(A)
check("never-started: falls back to ONE queued continue and says so", code == 0 and len(ox_continues()) == 1 and "QUEUED" in out and "fell back to queue" in out, (code, out, err))
check("never-started: logged not-attempted + queued-fallback", events("send_now")[-1]["result"] == "not-attempted" and events("continue")[-1]["send_now"] == "queued-fallback")

# ---- 10. local-executor thread -> queued fallback, no send-now session
reset(); snap(C, state="working", executor="local")
code, out, err = cont(C)
check("local executor: queued fallback, no plugin session", code == 0 and len(ox_continues()) == 1 and not fake_calls() and "not an orb" in out, (code, out, err))

# ---- 11. access guards unchanged with --now
reset(); snap(D, state="working", title="unlisted payouts thing")
code, out, err = cont(D, by="example-bot-3")
check("example-org bot, unlisted thread, no --reason: refused even with --now; nothing sent", code == 3 and not fake_calls() and not ox_continues(), (code, err))
code, out, err = cont(D, by="example-bot-3", reason="Steer the payout recon to use the replica only")
check("example-org bot with --reason + --now: self-registers then steers", code == 0 and "SENT NOW" in out and D in aw.al_load()["thread_ids"], (code, out, err))
reset(); snap(E, state="working")
code, out, err = cont(E, by="example-bot-3", account="example-bot-3")
check("example-bot-3 --now without --owner-ok: refused, nothing sent", code == 3 and not fake_calls() and not ox_continues(), (code, err))
code, out, err = cont(E, by="example-bot-2", account="example-org")
check("example-bot-2 --now on example-org: refused", code == 3 and not fake_calls(), err)

# ---- 12. the real plugin file: inert without the env var, uses the documented steer option, never retries
src = open(os.path.join(aw.SENDNOW_DIR, ".amp", "plugins", "sendnow.ts")).read()
check("plugin: inert unless AMP_SENDNOW_REQ is set", "if (!reqPath) return" in src)
check("plugin: appendUserMessage(..., { steer: true }) once per session, only for the requested thread",
      "appendUserMessage(" in src and "{ steer: true }" in src and "fired = true" in src and "event?.thread?.id !== req.thread" in src)


check("real .amp / keys untouched", real_untouched())
shutil.rmtree(TMP, ignore_errors=True)
print(f"\n{'ALL PASSED' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
