#!/usr/bin/env bash
# amp_login.sh <account> [start|status|cancel]
# Starts Amp's device-login flow for one account, stored in $AMP_CRED_ROOT/<acct>/ (700/600).
# Preferred: a long-lived API key via `amp_watch.py set-api-key` (survives snapshot restores).
# start  : runs `amp login` in tmux session amp-login-<acct> and prints the device link + code.
#          The account operator opens that link signed in as this machine's Amp account and confirms the code.
#          Never put the link or code in email. Codes expire fast: re-run start if invalid.
# status : prints whether this machine is signed in for that account (no secrets).  cancel: kills the tmux session.
# Never copy a host's login instead: refresh tokens rotate and the copy kills one side.
set -u
A=${1:?usage: amp_login.sh <account> [start|status|cancel]}; CMD=${2:-start}
[[ "$A" =~ ^[a-z0-9][a-z0-9._-]{0,63}$ ]] || { echo "bad account"; exit 2; }
S=amp-login-$A; umask 077
SELF_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
ROOT=${AMP_WATCH_ROOT:-${HELM_ROOT:-$(CDPATH= cd -- "$SELF_DIR/.." && pwd)}}
CR=${AMP_CRED_ROOT:-$ROOT/.amp}
mkdir -p $CR/$A/{data/amp,config/amp,state,cache}; chmod -R go-rwx $CR
case $CMD in
  start)
    tmux kill-session -t "$S" 2>/dev/null
    tmux new -d -s "$S" -x 200 -y 40 "bash -c '. \"$SELF_DIR/amp_env.sh\" $A; BROWSER=true amp login; sleep 300'"
    for i in 1 2 3 4 5 6 7 8; do sleep 2; tmux capture-pane -p -t "$S" | grep -q 'user_code' && break; done
    tmux capture-pane -p -t "$S" | grep -E 'https://|code shown matches' ;;
  status)
    ( . "$SELF_DIR/amp_env.sh" $A
      mode=$(python3 "$SELF_DIR/amp_api_keys.py" mode $A 2>/dev/null || echo device-login)
      echo "auth: $mode"
      amp usage 2>&1 | head -1
    )
    tmux capture-pane -p -t "$S" 2>/dev/null | grep -E "Logged in|Success|Waiting|expired" | tail -1 ;;
  cancel) tmux kill-session -t "$S" 2>/dev/null; echo cancelled ;;
esac
