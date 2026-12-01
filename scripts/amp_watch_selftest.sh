#!/usr/bin/env bash
# Run the offline generic watcher checks. This script never starts an Amp process.
set -euo pipefail
SELF_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
ROOT=${AMP_WATCH_ROOT:-${HELM_ROOT:-$(CDPATH= cd -- "$SELF_DIR/.." && pwd)}}
export AMP_WATCH_ROOT="$ROOT"
for test_file in \
  amp_watch_unittest.py \
  amp_watch_access_unittest.py \
  amp_watch_botlogin_unittest.py \
  amp_watch_perf_unittest.py \
  amp_watch_selfreg_unittest.py \
  amp_watch_sendnow_unittest.py \
  amp_watch_stall_unittest.py \
  amp_watch_subwake_unittest.py \
  amp_watch_policy_unittest.py \
  amp_watch_spaces_unittest.py \
  amp_watch_generic_unittest.py \
  amp_watch_doctor_unittest.py
do
  python3 "$SELF_DIR/$test_file"
done
echo "offline selftest: PASS"
