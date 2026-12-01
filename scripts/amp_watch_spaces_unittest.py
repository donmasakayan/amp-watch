#!/usr/bin/env python3
"""Offline spaces coverage. All Amp calls are stubbed and state is temporary."""
from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import subprocess
import sys

from _generic_test_support import Fixture, generic_config
from amp_watch_doctor import Doctor


def check(label, value, detail=""):
    if not value:
        raise AssertionError(f"{label}: {detail}")
    print(f"PASS {label}")


def cli(fn, **kw):
    out, err = io.StringIO(), io.StringIO()
    code = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            fn(argparse.Namespace(**kw))
        except SystemExit as exc:
            if isinstance(exc.code, int):
                code = exc.code
            else:
                code = 1
                print(str(exc.code), file=err)
    return code, out.getvalue(), err.getvalue()


def main():
    fixture = Fixture()
    try:
        aw = fixture.aw
        base = generic_config(
            accounts=["example-org", "example-workspace"],
            bot_logins={"example-bot": "example-org", "owner": "example-org"},
            admin_callers=["owner"],
            permissions=[{"bot": "example-bot", "accounts": ["example-org"], "mode": "allow"}],
            spaces={"example-space": {"id": "example-space-id", "url": "https://ampcode.com/threads/example-space-id", "project": "example-project"}},
        )
        fixture.config = base
        fixture.write_config()

        check("missing spaces is valid", aw.configured_spaces({}) == {})
        check("empty spaces is valid", aw.configured_spaces({"spaces": {}}) == {})
        doctor = Doctor(fixture.tmp, fixture.tmp, setup=False)
        doctor.check_spaces(None)
        doctor.check_spaces({})
        check("doctor accepts missing and empty spaces", not doctor.fatal)
        doctor.check_spaces({"Bad_Space": {"id": "example-space"}})
        check("doctor rejects invalid space config", doctor.fatal)
        doctor_url = Doctor(fixture.tmp, fixture.tmp, setup=False)
        doctor_url.check_spaces({"example-space": {"url": "https://ampcode.com/example-space"}})
        check("doctor rejects non-space URL", doctor_url.fatal)
        for route in ("threads", "spaces", "space"):
            route_doctor = Doctor(fixture.tmp, fixture.tmp, setup=False)
            route_doctor.check_spaces({"example-space": {"id": "example-space-id", "url": f"https://www.ampcode.com/{route}/example-space-id"}})
            check(f"doctor accepts /{route}/ URL", not route_doctor.fatal)
        resolved = aw.configured_spaces(base)["example-space"]
        check("space resolves by slug/id/url", all(aw.resolve_space(value, base)["slug"] == "example-space"
              for value in ("example-space", "example-space-id", "https://ampcode.com/threads/example-space-id")))
        check("space resolves every supported URL route", all(aw.resolve_space(f"https://www.ampcode.com/{route}/example-space-id", base)["slug"] == "example-space"
              for route in ("threads", "spaces", "space")))
        try:
            aw.resolve_space("https://ampcode.com/other/example-space-id", base)
            invalid_url = False
        except ValueError:
            invalid_url = True
        check("runtime rejects unsupported space URL path", invalid_url)
        try:
            aw.resolve_space("https://ampcode.com/thread/example-space-id", base)
            singular_thread = False
        except ValueError:
            singular_thread = True
        check("runtime rejects singular thread URL path", singular_thread)
        try:
            aw.configured_spaces({"spaces": {"Bad_Space": {"id": "x"}}})
            valid_slug = False
        except ValueError:
            valid_slug = True
        check("invalid space slug is rejected", valid_slug)
        try:
            aw.configured_spaces({"spaces": {"example-space": {"id": "one", "url": "https://ampcode.com/spaces/two"}}})
            mismatch = False
        except ValueError:
            mismatch = True
        check("mismatched id/url is rejected", mismatch)

        calls = []
        tid = "T-00000000-0000-4000-8000-000000000101"
        def fake_amp(acct, args, **kwargs):
            calls.append((acct, list(args)))
            if args[:1] == ["-ox"]:
                return 0, f"https://ampcode.com/threads/{tid}\n", ""
            if args[:2] == ["threads", "share"]:
                return 0, "ok", ""
            if args[:2] == ["threads", "export"]:
                return 0, json.dumps({"meta": {"visibility": "workspace"}}), ""
            if args[:2] == ["threads", "continue"]:
                return 0, "ok", ""
            if args[:2] == ["threads", "label"]:
                return 0, "ok", ""
            return 1, "", "unexpected"
        aw.amp = fake_amp
        prompt = fixture.tmp / "prompt.txt"
        prompt.write_text("Do the example space work")
        code, out, err = cli(aw.cmd_start, by="example-bot", account="example-org", prompt=None, prompt_file=str(prompt),
                              title="Example", lane=None, owner_ok=None, local=False, note=None, reason=None,
                              dry_run=False, mode=None, model=None, effort=None, project=None, orb_provider=None,
                              dir=None, label=None, space="example-space")
        start_call = next((args for _, args in calls if args[:1] == ["-ox"]), [])
        check("start passes canonical space, project, and applied label", code == 0 and ["--space", "example-space-id"] == start_call[start_call.index("--space"):start_call.index("--space") + 2]
              and "--project" in start_call and "example-project" in start_call and ["-l", "space-example-space"] == start_call[start_call.index("-l", start_call.index("--space")):start_call.index("-l", start_call.index("--space")) + 2], (code, out, err, start_call))

        # An unconfigured id is rejected before any Amp call.
        calls.clear()
        code, _, err = cli(aw.cmd_start, by="example-bot", account="example-org", prompt="x", prompt_file=None,
                           title=None, lane=None, owner_ok=None, local=False, note=None, reason=None,
                           dry_run=False, mode=None, model=None, effort=None, project=None, orb_provider=None,
                           dir=None, label=None, space="unconfigured-space")
        check("unconfigured space is refused before Amp", code != 0 and not calls)

        # Standalone label is local-policy first, uses the exact Amp argv, and
        # records a successful label in the existing search cache.
        calls.clear()
        code, out, err = cli(aw.cmd_space_label, by="owner", thread=tid, space="example-space", account="example-org")
        label_calls = [args for _, args in calls if args[:2] == ["threads", "label"]]
        check("admin can label an unsubscribed thread with exact argv", code == 0 and label_calls == [["threads", "label", tid, "space-example-space"]], (code, out, err, calls))
        cache_after_label = aw._load_space_cache()
        cached_labels = cache_after_label["example-space"]["accounts"]["example-org"]
        check("successful label is recorded in the existing cache", sum(row.get("id") == tid for row in cached_labels) == 1, cache_after_label)
        calls.clear()
        code, _, err = cli(aw.cmd_spaces, action="label", target=None, thread=tid, by="owner", space="example-space", account=None, json=False)
        check("spaces label alias resolves the known thread account", code == 0 and [args for _, args in calls if args[:2] == ["threads", "label"]] == [["threads", "label", tid, "space-example-space"]], (code, err, calls))
        calls.clear()
        code, _, err = cli(aw.cmd_space_label, by="owner", thread=tid, space="example-space", account="example-org")
        check("repeat label is idempotent in the cache", code == 0 and sum(row.get("id") == tid for row in aw._load_space_cache()["example-space"]["accounts"]["example-org"]) == 1, (code, err))
        calls.clear()
        code, _, err = cli(aw.cmd_space_label, by="example-bot-2", thread=tid, space="example-space", account="example-workspace")
        check("other bot is refused before Amp", code == 3 and not calls and "space labels" in err, (code, err, calls))
        calls.clear()
        code, _, err = cli(aw.cmd_space_label, by="owner", thread=tid, space="unconfigured-space", account="example-org")
        check("standalone unconfigured space is refused before Amp", code != 0 and not calls and "not configured" in err, (code, err, calls))

        # The original starter remains authorized through its durable local
        # record even after its subscription row is removed.
        aw.db().execute("DELETE FROM subs WHERE thread_id=? AND bot_slug=?", (tid, "example-bot"))
        calls.clear()
        code, _, err = cli(aw.cmd_space_label, by="example-bot", thread=tid, space="example-space", account="example-org")
        check("recorded starter can label without a subscription", code == 0 and not err, (code, err, calls))
        aw.db().execute("INSERT OR IGNORE INTO subs(thread_id, account, bot, bot_slug, created_at) VALUES(?,?,?,?,?)", (tid, "example-org", "example-bot", "example-bot", aw.iso()))

        # A subscribed owner may label a continue. A non-owner is refused first.
        aw.db().execute("INSERT OR IGNORE INTO subs(thread_id, account, bot, bot_slug, created_at) VALUES(?,?,?,?,?)", (tid, "example-org", "example-bot", "example-bot", aw.iso()))
        aw.snapshot = lambda *args, **kwargs: {"tid": tid, "title": "Example", "state": "finished", "executor": "sandbox",
                                              "msg_id": "M-example", "nmsgs": 2, "activity": "2026-12-01T00:00:00+00:00", "text": "done",
                                              "raw_state": "idle", "stop": None}
        calls.clear()
        code, _, err = cli(aw.cmd_continue, by="example-bot", thread=tid, account="example-org", prompt="continue", prompt_file=None,
                           lane=None, owner_ok=None, local=False, note=None, reason=None, dry_run=False, steer=False,
                           queue=True, space="example-space")
        cont_call = next((args for _, args in calls if args[:2] == ["threads", "continue"]), [])
        check("continue passes canonical space and applied label", code == 0 and cont_call == ["threads", "continue", tid, "--no-archive-after-execute", "--space", "example-space-id", "-l", "space-example-space", "-ox", "continue"], cont_call)
        calls.clear()
        code, _, err = cli(aw.cmd_continue, by="example-bot-2", thread=tid, account="example-org", prompt="continue", prompt_file=None,
                           lane=None, owner_ok=None, local=False, note=None, reason=None, dry_run=False, steer=False,
                           queue=True, space="example-space")
        check("non-owner space continue is refused", code == 3 and not calls and "space labels" in err)

        # Dry-run never snapshots or probes account discovery, including when
        # the caller did not supply --account and the thread is unknown.
        aw.snapshot = lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("dry-run snapshot"))
        calls.clear()
        unknown_tid = "T-00000000-0000-4000-8000-000000000999"
        code, _, err = cli(aw.cmd_continue, by="example-bot", thread=unknown_tid, account=None, prompt="check", prompt_file=None,
                           lane=None, owner_ok=None, local=False, note=None, reason=None, dry_run=True, steer=False,
                           queue=True, space=None)
        check("continue dry-run makes no Amp call without account", code != 0 and not calls and "configured account" in err, (code, err, calls))

        # Send-now is an observer: it receives no --space and no prompt; the
        # label is a separate threads label call.
        calls.clear()
        aw.snapshot = lambda *args, **kwargs: {"tid": tid, "title": "Example", "state": "working", "executor": "sandbox",
                                              "msg_id": "M-example-2", "nmsgs": 3, "activity": "2026-12-01T00:00:00+00:00", "text": "working",
                                              "raw_state": "working", "stop": None}
        aw.sendnow_plan = lambda *args, **kwargs: ("steer", "fixture")
        aw.send_now = lambda *args, **kwargs: {"result": "steered", "detail": "fixture"}
        code, _, err = cli(aw.cmd_continue, by="example-bot", thread=tid, account="example-org", prompt="steer", prompt_file=None,
                           lane=None, owner_ok=None, local=False, note=None, reason=None, dry_run=False, steer=True,
                           queue=False, space="example-space")
        check("send-now observer has no space or dummy message", code == 0 and not any("--space" in args or "-l" in args for _, args in calls if args[:2] == ["threads", "continue"]), (code, err, calls))
        check("send-now applies label separately with exact argv", [args for _, args in calls if args[:2] == ["threads", "label"]] == [["threads", "label", tid, "space-example-space"]], calls)

        # Search across accounts, dedupe by id, and use search results for list counts.
        def search_amp(acct, args, **kwargs):
            if args[:2] != ["threads", "search"]:
                return 0, "{}", ""
            if args[2] == "label:space-example-space":
                rows = [{"id": "T-shared", "title": "Shared current", "updated": "2026-12-01", "url": "https://ampcode.com/threads/T-shared", "ownerBot": "example-bot"},
                        {"id": "T-current", "title": "Current", "updated": "2026-12-03", "ownerBot": "example-bot"}]
                if acct == "example-workspace":
                    rows.append({"id": "T-other", "title": "Other", "updated": "2026-12-02", "ownerBot": "example-bot-2"})
            else:
                rows = [{"id": "T-shared", "title": "Shared legacy", "updated": "2026-12-02", "url": "https://ampcode.com/threads/T-shared", "ownerBot": "example-bot"},
                        {"id": "T-legacy", "title": "Legacy", "updated": "2026-12-01", "ownerBot": "example-bot"}]
            return 0, json.dumps(rows), ""
        aw.amp = search_amp
        rows, errors = aw.space_search(resolved, cfg=base)
        check("space search reads applied and legacy labels, spans accounts, and dedupes", not errors and {row["id"] for row in rows} == {"T-shared", "T-current", "T-legacy", "T-other"}
              and next(row for row in rows if row["id"] == "T-shared")["title"] == "Shared legacy", rows)
        # A legacy read is compatibility-only: an unavailable old label must
        # not make a successful current-label listing fail.
        def current_only_search(acct, args, **kwargs):
            if args[2] == "label:space-example-space":
                return 0, json.dumps([{"id": "T-current-only", "title": "Current only"}]), ""
            return 1, "", "legacy label unavailable"
        aw.amp = current_only_search
        rows, errors = aw.space_search(resolved, account="example-org", cfg=base)
        check("legacy search error does not fail current listing", not errors and {row["id"] for row in rows} == {"T-current-only"}, (rows, errors))
        cache_path = aw._space_cache_path()
        os.makedirs(os.path.dirname(cache_path), exist_ok=True)
        with open(cache_path, "w", encoding="utf-8") as cache_file:
            cache_file.write(json.dumps({"example-space": {"accounts": {
            "example-org": [{"id": "T-cache-success", "title": "stale success"}],
            "example-workspace": [{"id": "T-cache-failed", "title": "cached failed"}],
        }}}))
        def partial_search(acct, args, **kwargs):
            if acct == "example-workspace":
                return 1, "", "offline fixture"
            return 0, json.dumps([{"id": "T-current", "title": "Current"}]), ""
        aw.amp = partial_search
        rows, errors = aw.space_search(resolved, cfg=base)
        check("cache fallback is limited to failed account", {row["id"] for row in rows} == {"T-current", "T-cache-failed"} and errors, rows)
        code, _, err = cli(aw.cmd_spaces, action="threads", space="example-space", account="unknown-account", json=False)
        check("unknown search account is a clean error", code != 0 and "configured account" in err, err)
        def failed_search(acct, args, **kwargs):
            return 1, "", "search unavailable"
        aw.amp = failed_search
        os.remove(cache_path)
        code, out, err = cli(aw.cmd_spaces, action="threads", space="example-space", account="example-org", json=True)
        check("json total search failure is an error", code != 0 and not out and "space search failed" in err, (code, out, err))
        aw.amp = search_amp
        code, out, err = cli(aw.cmd_spaces, action="list", space=None, account=None, json=False)
        check("space list count comes from merged search", code == 0 and "example-space: 4 thread(s)" in out, out)
        code, out, err = cli(aw.cmd_spaces, action="threads", space="example-space", account=None, json=False)
        check("space threads prints title/id/updated/url/owner", code == 0 and "Shared" in out and "T-shared" in out and "example-bot" in out, out)
        result = subprocess.run([sys.executable, aw.__file__, "spaces", "create"], capture_output=True, text=True, env=dict(os.environ))
        check("spaces create is not a command", result.returncode != 0 and "invalid choice" in result.stderr)
    finally:
        fixture.close()


if __name__ == "__main__":
    main()
    print("amp_watch_spaces_unittest: PASS")
