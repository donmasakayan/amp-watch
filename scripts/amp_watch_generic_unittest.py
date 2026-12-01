#!/usr/bin/env python3
"""Offline checkout hygiene checks and the generic scanner canary contract."""
from __future__ import annotations

import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CANARY = "BANNEDCANARYTERM"
EXPECTED_NEW_SCRIPTS = {
    "scripts/amp_watch_doctor.py",
    "scripts/amp_watch_doctor.sh",
    "scripts/amp_watch_doctor_unittest.py",
    "scripts/amp_watch_spaces_unittest.py",
}


def display_path(path):
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def scan(extra=()):
    findings = []
    for path in map(Path, extra):
        try:
            rel = display_path(path)
            text = path.read_text(errors="replace")
        except (OSError, ValueError):
            continue
        for line_no, line in enumerate(text.splitlines(), 1):
            if CANARY in line:
                findings.append(f"{rel}:{line_no}: {CANARY}")
    return findings


def untracked_scripts():
    """Return untracked scripts paths, or None when this is not a Git checkout."""
    try:
        out = subprocess.check_output(
            ["git", "status", "--porcelain", "--untracked-files=all"],
            cwd=ROOT,
            text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return None
    return [line[3:] for line in out.splitlines()
            if line.startswith("?? scripts/") and line[3:] not in EXPECTED_NEW_SCRIPTS]


def ignored_fixture_debris():
    """Find ignored fixture or validation scratch paths left in the checkout."""
    paths = list((ROOT / "scripts").glob("aw-ut-*"))
    for name in (".final-validation.txt", ".amp-watch-main.out"):
        path = ROOT / name
        if path.exists():
            paths.append(path)
    return paths


def main():
    untracked = untracked_scripts()
    if untracked is None:
        print("generic status: SKIP (not a Git checkout)")
    elif untracked:
        raise SystemExit("untracked scripts files:\n" + "\n".join(untracked))
    else:
        print("generic status: PASS")
    debris = ignored_fixture_debris()
    if debris:
        raise SystemExit("fixture scratch left in checkout:\n" + "\n".join(map(str, debris)))

    with tempfile.NamedTemporaryFile("w", prefix="generic-scan-", delete=False) as handle:
        path = Path(handle.name)
        handle.write(f"self-check {CANARY} marker\n")
    try:
        findings = scan([path])
    finally:
        path.unlink(missing_ok=True)
    path_name = display_path(path)
    self_check = any(path_name in item for item in findings)
    findings = [item for item in findings if path_name not in item]
    if not self_check:
        raise SystemExit("generic scan self-check failed")
    if findings:
        raise SystemExit("generic scan findings:\n" + "\n".join(findings))
    print("generic scan: PASS")


if __name__ == "__main__":
    main()
