#!/usr/bin/env python3
"""Offline behavior checks for canonical policy settings."""
import json
import warnings

from _generic_test_support import Fixture, check


def write_config(fixture, value):
    (fixture.tmp / "state" / "amp-watch" / "config.json").write_text(json.dumps(value) + "\n")


def body(fixture):
    aw = fixture.aw
    base = {
        "accounts": ["example-bot"],
        "policy": {
            "require_send_choice": True,
            "send_now_enabled": False,
            "selfreg_min_reason_chars": 17,
            "live_tests_require_owner_ok": True,
            "hold_exemptions_require_owner": True,
            "child_env_keep": [],
        },
    }

    # Canonical nested values win over every deprecated spelling, while all
    # present deprecated keys still produce a warning.
    mixed = json.loads(json.dumps(base))
    mixed["policy"]["selfreg_min_reason12"] = False
    mixed["selfreg_min_reason_chars"] = 23
    mixed["selfreg_min_reason12"] = True
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        write_config(fixture, mixed)
        cfg = aw.load_cfg()
    check("nested canonical policy wins", cfg["policy"]["selfreg_min_reason_chars"] == 17)
    check("all ignored policy aliases warn", len(seen) == 3)

    # The nested old alias is the next fallback; its old false value disables
    # the check even when both flattened spellings are also present.
    nested_old = json.loads(json.dumps(base))
    nested_old["policy"].pop("selfreg_min_reason_chars")
    nested_old["policy"]["selfreg_min_reason12"] = False
    nested_old["selfreg_min_reason_chars"] = 23
    nested_old["selfreg_min_reason12"] = True
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        write_config(fixture, nested_old)
        cfg = aw.load_cfg()
    check("nested old false maps to zero", cfg["policy"]["selfreg_min_reason_chars"] == 0)
    check("nested old and ignored top-level aliases warn", len(seen) == 3)

    top_only = json.loads(json.dumps(base))
    top_only["policy"].pop("selfreg_min_reason_chars")
    top_only["selfreg_min_reason_chars"] = 9
    top_only["selfreg_min_reason12"] = False
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        write_config(fixture, top_only)
        cfg = aw.load_cfg()
    check("top-level canonical fallback works", cfg["policy"]["selfreg_min_reason_chars"] == 9)
    check("top-level deprecated copies warn", len(seen) == 2)

    no_policy = {"accounts": ["example-bot"]}
    write_config(fixture, no_policy)
    check("policy defaults are preserved", aw.load_cfg()["policy"] == aw.DEFAULT_CFG["policy"])

    owner_cfg = {"owner_ok": "canonical"}
    check("canonical owner approval matches", aw.owner_ok_match("canonical", owner_cfg))
    check("wrong owner approval does not match", not aw.owner_ok_match("different-token", owner_cfg))
    args = type("Args", (), {"owner_ok": "canonical"})()
    check("canonical owner flag is read", aw.owner_ok_arg(args) == "canonical")

    check("direct nested policy value is canonical", aw.policy_value({"policy": {"send_now_enabled": True}, "send_now_enabled": False}, "send_now_enabled") is True)


def main():
    fixture = Fixture()
    try:
        body(fixture)
        print("policy compatibility: PASS")
    finally:
        fixture.close()


if __name__ == "__main__":
    main()
