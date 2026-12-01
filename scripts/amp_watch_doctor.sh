#!/usr/bin/env bash
# Read-only local checks for the Amp Watch runtime. Use `setup` to create only
# files that are absent. This script never logs in, starts a process, installs
# a program, contacts a network, or prints a secret.
set -euo pipefail

SELF_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
SOURCE_ROOT=$(CDPATH= cd -- "$SELF_DIR/.." && pwd)
ROOT=${AMP_WATCH_ROOT:-$SOURCE_ROOT}
MODE=check

case "${1:-}" in
  "") ;;
  setup|--setup) MODE=setup ;;
  --root)
    [ "$#" -ge 2 ] || { echo "MISSING root argument; next: pass a directory after --root"; exit 1; }
    ROOT=$2
    shift 2
    [ "$#" -eq 0 ] || { echo "MISSING unsupported doctor argument; next: use setup or --setup"; exit 1; }
    ;;
  *) echo "MISSING unsupported doctor argument; next: use setup or --setup"; exit 1 ;;
esac

if ! command -v python3 >/dev/null 2>&1; then
  echo "MISSING Python3; next: install Python3 with owner approval"
  exit 1
fi

export AMP_WATCH_ROOT="$ROOT"
exec python3 "$SELF_DIR/amp_watch_doctor.py" --root "$ROOT" --source-root "$SOURCE_ROOT" --mode "$MODE"
