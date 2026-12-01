#!/usr/bin/env python3
"""Render the generic Amp Watch skill template for one configured caller."""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
TEMPLATE = ROOT / "skills" / "amp-watch" / "SKILL.md.template"
PLACEHOLDERS = ("BOT_NAME", "ROOT", "LOGIN_SLOT", "OWNER_LABEL", "HANDOFF_BOT")


def render(values, template_path=TEMPLATE):
    text = Path(template_path).read_text(encoding="utf-8")
    for name in PLACEHOLDERS:
        text = re.sub(r"(?<![A-Za-z0-9_])" + re.escape(name) + r"(?![A-Za-z0-9_])", values[name], text)
    unresolved = sorted(set(re.findall(r"\b[A-Z][A-Z0-9_]+\b", text)) & set(PLACEHOLDERS))
    if unresolved:
        raise ValueError("unresolved placeholders: " + ", ".join(unresolved))
    return text


def main(argv=None):
    parser = argparse.ArgumentParser(description="render the Amp Watch skill template")
    parser.add_argument("--bot-name", required=True)
    parser.add_argument("--root", required=True)
    parser.add_argument("--login-slot", required=True)
    parser.add_argument("--owner-label", required=True)
    parser.add_argument("--handoff-bot", required=True)
    parser.add_argument("--template", type=Path, default=TEMPLATE)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    values = {"BOT_NAME": args.bot_name, "ROOT": args.root, "LOGIN_SLOT": args.login_slot,
              "OWNER_LABEL": args.owner_label, "HANDOFF_BOT": args.handoff_bot}
    try:
        result = render(values, args.template)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(result, encoding="utf-8")
    else:
        sys.stdout.write(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
