#!/usr/bin/env bash
# amp_watch_start.sh - supervisor for the Amp thread watcher daemon.
#   amp_watch_start.sh [start|stop|restart|status]
# Supervisor: restarts amp_watch.py run when it exits; heartbeat watchdog kills a wedged daemon (no heartbeat 120 s).
# Per-stream quiet-reconnect lives inside the daemon (stream_quiet_s).
set -uo pipefail
SELF=$(readlink -f "$0")
SELF_DIR=$(dirname "$SELF")
ROOT=${AMP_WATCH_ROOT:-${HELM_ROOT:-$(CDPATH= cd -- "$SELF_DIR/.." && pwd)}}
ST=${AMP_WATCH_DIR:-$ROOT/state/amp-watch}
BIN=${AMP_BIN:-$HOME/.local/bin/amp}
PIDF=$ST/supervisor.pid
LOG=$ST/supervisor.log
HB=$ST/heartbeat
umask 077
mkdir -p "$ST"
running() { [[ -f "$PIDF" ]] && kill -0 "$(cat "$PIDF")" 2>/dev/null; }
supervise() {
  echo $$ > "$PIDF"
  trap 'echo "$(date -Iseconds) supervisor exiting" >> "$LOG"; rm -f "$PIDF"; kill 0 2>/dev/null' EXIT
  local backoff=5
  while true; do
    [[ -x "$BIN" ]] || { echo "$(date -Iseconds) amp binary missing at $BIN; run amp_watch_ensure.sh or set AMP_BIN" >> "$LOG"; sleep 60; continue; }
    python3 "$ROOT/scripts/amp_watch.py" run >>"$ST/daemon.out" 2>&1 &
    local dpid=$! t0; t0=$(date +%s)
    echo "$(date -Iseconds) daemon started pid $dpid" >> "$LOG"
    local last; last=$(date +%s)
    while kill -0 "$dpid" 2>/dev/null; do
      sleep 20
      local hb now; hb=$(cat "$HB" 2>/dev/null); now=$(date +%s)
      # A long scheduler pause means every process was frozen.
      # The heartbeat is stale only because of the pause; give the daemon a fresh grace window instead of killing it.
      if (( now - last > 60 )); then echo "$(date -Iseconds) scheduler pause detected ($((now-last))s gap); heartbeat grace, not killing daemon $dpid" >> "$LOG"; t0=$now; last=$now; continue; fi
      last=$now
      [[ "$hb" =~ ^[0-9]+$ ]] || continue   # missing/partial heartbeat read (mid-write): skip this check
      if (( now - t0 > 90 && now - hb > 120 )); then
        echo "$(date -Iseconds) heartbeat stale $((now-hb))s; killing daemon $dpid" >> "$LOG"; kill -TERM "$dpid" 2>/dev/null; sleep 5; kill -KILL "$dpid" 2>/dev/null; break
      fi
    done
    wait "$dpid" 2>/dev/null; rc=$?
    pkill -f "amp top --stream-jsonl" -P "$dpid" 2>/dev/null
    if (( $(date +%s) - t0 > 120 )); then backoff=5; else backoff=$(( backoff < 120 ? backoff*2 : 120 )); fi
    echo "$(date -Iseconds) daemon exited rc=$rc; restart in ${backoff}s" >> "$LOG"
    sleep "$backoff"
  done
}
case "${1:-start}" in
  start)
    [[ -e "$ST/DISABLED" ]] && { echo "DISABLED flag set ($ST/DISABLED): waiting for independent Amp logins"; exit 0; }
    if running; then echo "already running (pid $(cat "$PIDF"))"; exit 0; fi
    nohup setsid bash "$SELF" __supervise >/dev/null 2>&1 &
    sleep 1; echo "started supervisor pid $(cat "$PIDF" 2>/dev/null)" ;;
  __supervise) supervise ;;
  stop)
    _stop_one() {
      local pid="${1:-}"
      [[ "$pid" =~ ^[0-9]+$ ]] || return 0
      pkill -TERM -P "$pid" 2>/dev/null || true
      kill -TERM "$pid" 2>/dev/null || true
    }
    if running; then
      _spid=$(cat "$PIDF")
      kill -TERM -- -"$_spid" 2>/dev/null || _stop_one "$_spid"
      echo stopped
    else
      echo "not running"
    fi
    if [[ -f "$ST/daemon.pid" ]]; then
      _stop_one "$(cat "$ST/daemon.pid" 2>/dev/null || true)"
    fi
    # Only this tree's daemon. Do not match every amp_watch.py or amp top on the box.
    if command -v pgrep >/dev/null 2>&1; then
      while read -r _p; do
        [[ "$_p" =~ ^[0-9]+$ ]] || continue
        kill -TERM "$_p" 2>/dev/null || true
      done < <(pgrep -f "$ROOT/scripts/amp_watch.py run" || true)
    fi
    true ;;
  restart) bash "$SELF" stop; sleep 2; bash "$SELF" start ;;
  status) running && echo "supervisor: running (pid $(cat "$PIDF"))" || echo "supervisor: not running"; python3 "$ROOT/scripts/amp_watch.py" status ;;
  *) echo "usage: $0 [start|stop|restart|status]"; exit 2 ;;
esac
