#!/usr/bin/env python3
"""Offline tests: --by maps to a per-bot Amp login and API key (v2). One shared daemon, five logins.
amp() is stubbed: no Amp calls, no real wakes. Run: python3 amp_watch_botlogin_unittest.py (exit 0 = pass)."""
import argparse, atexit, contextlib, datetime as dt, io, json, os, shutil, sys, tempfile, warnings
from _generic_test_support import generic_config

TMP = tempfile.mkdtemp(prefix="aw-ut-")
atexit.register(shutil.rmtree, TMP, ignore_errors=True)
os.environ["AMP_WATCH_DIR"] = TMP
for _k in [k for k in os.environ if k.startswith("AMP_API_KEY")]:
    os.environ.pop(_k, None)
os.environ["AMP_API_KEYS_FILE"] = os.path.join(TMP, ".amp-api-keys.local.json")
os.environ["AMP_OP_DISABLED"] = "1"
os.environ["AMP_WATCH_TEST_ROSTER"] = "1"
REAL_AMP_DIR = os.environ.get("AMP_WATCH_REAL_AMP_DIR_SENTINEL", os.path.join(os.path.dirname(os.path.abspath(__file__)), ".real-amp-sentinel"))
def _real_stat():
    out = {}
    for root, _d, files in os.walk(REAL_AMP_DIR):
        for fn in files:
            try: st = os.stat(os.path.join(root, fn)); out[os.path.join(root, fn)] = (st.st_mtime_ns, st.st_size)
            except OSError: pass
    return out
REAL_BEFORE = _real_stat()
REAL_KEYS_FILE = os.environ.get("AMP_WATCH_REAL_KEYS_SENTINEL", os.path.join(os.path.dirname(os.path.abspath(__file__)), ".real-keys-sentinel.json"))
REAL_KEYS_BEFORE = os.path.exists(REAL_KEYS_FILE)
def real_untouched():
    return (set(_real_stat()) == set(REAL_BEFORE) and aw.AMP_BIN.startswith(TMP) and aw.AMP_CRED_ROOT.startswith(TMP)
            and aw.LOGIN_SH.startswith(TMP) and aw.aak.keys_file().startswith(TMP)
            and os.path.exists(REAL_KEYS_FILE) == REAL_KEYS_BEFORE)
FAKE = os.path.join(TMP, "fake"); os.makedirs(FAKE)
os.environ["FAKE_AMP_DIR"] = FAKE
os.environ["AMP_CRED_ROOT"] = os.path.join(TMP, ".amp")
os.environ["AMP_LOGIN_SH"] = os.path.join(TMP, "fake_login.sh")
open(os.environ["AMP_LOGIN_SH"], "w").write('''#!/usr/bin/env bash
echo "$1" >> "$FAKE_AMP_DIR/login_calls"
echo "Opening: https://ampcode.com/auth/cli/device?user_code=TEST-$1-0000"
''')
for _a in ("example-org", "example-workspace", "example-bot-3", "example-bot-2", "owner"):
    os.makedirs(os.path.join(TMP, ".amp", _a, "data", "amp"), mode=0o700)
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
print("[]")
''')
os.chmod(os.environ["AMP_BIN"], 0o755)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import amp_watch as aw
import amp_api_keys as aak
assert aw.AMP_BIN.startswith(TMP) and aw.AMP_CRED_ROOT.startswith(TMP), "refusing to run against real amp/creds"

FAILS = []
def check(name, cond, extra=""):
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(extra)) if (extra and not cond) else ""))
    if not cond: FAILS.append(name)

# Fixture: five example-org-workspace logins, example-bot/example-bot-2 mapped, distinct fake keys (never real).
EXAMPLE_ORG_KEY = "test-example-org-key-" + ("h" * 24)   # length 37
EXAMPLE_BOT_2_KEY = "test-example-bot-2-key-" + ("c" * 28)   # length 41
assert len(EXAMPLE_ORG_KEY) != len(EXAMPLE_BOT_2_KEY)
json.dump(generic_config(accounts=["example-org", "example-workspace", "example-bot-3", "example-bot-2", "owner"]),
          open(os.path.join(TMP, "config.json"), "w"))
aak.store_api_key("example-org", EXAMPLE_ORG_KEY, also_op=False)
aak.store_api_key("example-workspace", EXAMPLE_BOT_2_KEY, also_op=False)
json.dump(generic_config(
    batch_window_s=0, min_wake_gap_s=0, flap_gap_s=0,
    accounts=["example-org", "example-workspace", "example-bot-3", "example-bot-2", "owner"],
    bot_logins={"example-bot": "example-org", "example-org": "example-org", "example-bot-2": "example-workspace", "owner": "owner"},
    title_prefixes={"example-bot": "[example-bot]", "example-org": "[example-bot]", "example-bot-2": "[example-bot-2]", "example-workspace": "[example-bot-2]", "owner": "[owner]"},
    orb_provider="workspace-test-orbs",
    roster={"example-bot": "00000000-0000-4000-8000-000000000011", "example-bot-2": "00000000-0000-4000-8000-000000000012",
            "owner": "00000000-0000-4000-8000-000000000099"},
    selfreg_accounts=["example-org", "example-workspace"],
    send_now_enabled=False,
    allowed_models=["generic/model-v1"], default_model="generic/model-v1",
), open(os.path.join(TMP, "config.json"), "w"))

AMPCALLS = []
NEWTID = {"n": 0}

def keylen(acct):
    return int(aak.public_meta(acct).get("length") or 0)

def fake_amp(acct, args, **kw):
    AMPCALLS.append((acct, list(args), keylen(acct)))
    if args[:1] == ["-ox"]:
        NEWTID["n"] += 1
        tid = "T-00000000-0000-4000-8000-%012d" % NEWTID["n"]
        return 0, f"https://ampcode.com/threads/{tid}\n", ""
    if args[:2] == ["threads", "share"]:
        return 0, "Set visibility to workspace\n", ""
    if args[:2] == ["threads", "export"]:
        tid = args[2] if len(args) > 2 else ""
        return 0, json.dumps({"id": tid, "meta": {"visibility": "workspace"}}), ""
    if args[:2] == ["threads", "continue"]:
        return 0, "ok", ""
    return 1, "", "unexpected"
aw.amp = fake_amp

def cli(fn, **kw):
    out, err = io.StringIO(), io.StringIO(); code = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try: fn(argparse.Namespace(**kw))
        except SystemExit as e: code = e.code if isinstance(e.code, int) else 1
    return code, out.getvalue(), err.getvalue()

PF = os.path.join(TMP, "prompt.txt"); open(PF, "w").write("Please do the assigned work now.")
REASON = "Quarterly workspace bot check: run the start path"
def start(by, account=None, reason=REASON, title="plain work", dry=False):
    return cli(aw.cmd_start, by=by, account=account, prompt=None, prompt_file=PF, title=title, lane=None,
               owner_ok=None, local=False, note=None, reason=reason, dry_run=dry, mode=None, model=None,
               effort=None, project=None, orb_provider=None, dir=None, label=None)

check("bot_login: example-bot -> example-org, example-bot-2 -> example-workspace", aw.bot_login("example-bot") == "example-org" and aw.bot_login("example-bot-2") == "example-workspace")
check("cfg_accounts is the five workspace logins", aw.cfg_accounts() == ["example-org", "example-workspace", "example-bot-3", "example-bot-2", "owner"], aw.cfg_accounts())
check("keys have distinct lengths (no values asserted)", keylen("example-org") == len(EXAMPLE_ORG_KEY) and keylen("example-workspace") == len(EXAMPLE_BOT_2_KEY) and keylen("example-org") != keylen("example-workspace"))

code, _, err = start("example-bot", account="example-bot-2")
check("example-bot cannot start on the example-bot-2 login", code == 3 and "may only use the example-org account" in err, err)
check("refused start made no Amp call", not AMPCALLS, AMPCALLS)

AMPCALLS.clear()
code, out, err = start("example-bot", account="example-org")
ox = [c for c in AMPCALLS if c[1][:1] == ["-ox"]]
check("example-bot --account example-org: start proceeds", code == 0 and "started T-" in out, (code, out, err))
check("start used the example-org login", ox and ox[0][0] == "example-org", ox)
check("start used the example-org API key (length only)", ox and ox[0][2] == len(EXAMPLE_ORG_KEY), ox)
check("title prefixed [example-bot]", ox and any("🤖 [example-bot]" in str(x) for x in ox[0][1]), ox)
check("pinned --model generic/model-v1", ox and "--model" in ox[0][1] and "generic/model-v1" in ox[0][1], ox)
check("pinned --orb-provider from config", ox and "--orb-provider" in ox[0][1] and "workspace-test-orbs" in ox[0][1], ox)
check("visibility share+verify ran", any(c[1][:2] == ["threads", "share"] and "workspace" in c[1] for c in AMPCALLS)
      and "visibility: workspace (verified)" in out, out)

# A blank default leaves model selection to the Amp account; an allowlist still gates explicit/configured choices.
cfg_path = os.path.join(TMP, "config.json")
cfg_saved = json.load(open(cfg_path))
cfg_no_model = dict(cfg_saved); cfg_no_model["default_model"] = ""; cfg_no_model["allowed_models"] = []
json.dump(cfg_no_model, open(cfg_path, "w"))
AMPCALLS.clear()
code, out, err = start("example-bot", account="example-org")
ox = [c for c in AMPCALLS if c[1][:1] == ["-ox"]]
check("blank default_model omits --model", code == 0 and ox and "--model" not in ox[0][1], (code, out, err, ox))
cfg_restrict = dict(cfg_no_model); cfg_restrict["default_model"] = "generic/model-v1"; cfg_restrict["allowed_models"] = ["generic/other"]
json.dump(cfg_restrict, open(cfg_path, "w"))
AMPCALLS.clear()
code, out, err = start("example-bot", account="example-org")
check("allowed_models rejects a configured model outside the list", code != 0 and not AMPCALLS, (code, out, err))
cfg_alias = dict(cfg_no_model); cfg_alias.pop("default_model", None); cfg_alias["model"] = "generic/model-v1"
json.dump(cfg_alias, open(cfg_path, "w"))
with warnings.catch_warnings(record=True) as seen:
    warnings.simplefilter("always")
    check("deprecated top-level model alias loads with warning", aw.load_cfg().get("default_model") == "generic/model-v1"
          and any("model" in str(w.message) and "default_model" in str(w.message) for w in seen), [str(w.message) for w in seen])
json.dump(cfg_saved, open(cfg_path, "w"))

AMPCALLS.clear()
code, out, err = start("example-bot", account=None)
ox = [c for c in AMPCALLS if c[1][:1] == ["-ox"]]
check("example-bot without --account defaults to example-org", code == 0 and ox and ox[0][0] == "example-org" and ox[0][2] == len(EXAMPLE_ORG_KEY), (code, out, err, ox))

AMPCALLS.clear()
code, out, err = start("example-bot-2", account="example-workspace")
ox = [c for c in AMPCALLS if c[1][:1] == ["-ox"]]
check("example-bot-2 uses the example-workspace login and its own key length", code == 0 and ox and ox[0][0] == "example-workspace" and ox[0][2] == len(EXAMPLE_BOT_2_KEY), (code, ox))
check("example-bot-2 title prefixed [example-bot-2]", ox and any("🤖 [example-bot-2]" in str(x) for x in ox[0][1]), ox)

ok, why = aw.check_access("example-bot", "example-org", "start", title="x", reason=REASON)
check("example-bot on example-org is allowed (selfreg or allowlist path)", ok, why)
ok, why = aw.check_access("example-bot", "example-workspace", "start", title="x", reason=REASON)
check("example-bot on example-workspace is refused by mapping, not by allowlist", (not ok) and "example-org account" in why, why)

# Unmapped example-org bot still cannot use a new slot
ok, why = aw.check_access("example-bot-3", "example-org", "start", title="x", reason=REASON)
check("example-bot-3 without owner approval is refused", (not ok) and "Owner approval required" in why, why)

check("real .amp / keys untouched", real_untouched())
shutil.rmtree(TMP, ignore_errors=True)
print(f"\n{'ALL PASSED' if not FAILS else 'FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
