#!/usr/bin/env bash
# amp_watch_ensure.sh - idempotent: keep the Amp CLI, the cron hook and the
# amp_watch supervisor alive. Call from cron (@reboot + */5, tag # amp-watch-ensure).
#   bash amp_watch_ensure.sh            ensure      |   --status   one line, no changes
# Exit: 0 ok | 1 something could not be fixed (e.g. login expired / missing; credentials are never restored from a backup)
set -u
# semver-ish only (1.2.3, v1.2.3, 1.2.3-rc.1). Rejects paths, spaces, and shell metacharacters.
amp_cli_version_ok() {
  [[ "${1:-}" =~ ^v?[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.]+)?$ ]]
}
if [ "${1:-}" = "--check-version" ]; then
  amp_cli_version_ok "${2:-}"
  exit $?
fi
SELF_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
DIR=${AMP_WATCH_ROOT:-${HELM_ROOT:-$(CDPATH= cd -- "$SELF_DIR/.." && pwd)}}
ST=${AMP_WATCH_DIR:-$DIR/state/amp-watch}; CR=${AMP_CRED_ROOT:-$DIR/.amp}
BIN=${AMP_BIN:-$HOME/.local/bin/amp}
umask 077
pid=$(cat "$ST/supervisor.pid" 2>/dev/null || true)
up=""; [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && up=$pid
[ "${1:-}" = "--status" ] && { echo "amp_watch: supervisor=${up:-down}$([ -e "$ST/HOLD" ] && echo ' HOLD=on')"; exit 0; }
[ -e "$ST/DISABLED" ] && { echo "amp_watch: DISABLED flag set (waiting for independent Amp logins; see README)"; exit 0; }
rc=0
# 1 amp binary (checksum-verified download from the official Amp CLI channel)
if [ ! -x "$BIN" ]; then
  mkdir -p "$(dirname "$BIN")"
  V=$(curl -fsSL --max-time 30 https://static.ampcode.com/cli/cli-version.txt | tr -d '[:space:]')
  if ! amp_cli_version_ok "$V"; then
    echo "amp_watch_ensure: refusing amp version string"; rc=1
  elif curl -fsSL --max-time 180 "https://static.ampcode.com/cli/$V/amp-linux-x64.gz" -o "$BIN.gz" && \
    curl -fsSL --max-time 30 "https://static.ampcode.com/cli/$V/linux-x64-amp.sha256" -o "$BIN.sha" && \
    gunzip -f "$BIN.gz" && [ "$(cut -d' ' -f1 "$BIN.sha")" = "$(sha256sum "$BIN" | cut -d' ' -f1)" ] && chmod 755 "$BIN"; then
    echo "amp_watch_ensure: reinstalled amp $V"
  fi
  rm -f "$BIN.sha" "$BIN.gz"; [ -x "$BIN" ] || { echo "amp_watch_ensure: amp install FAILED"; rc=1; }
fi
# 2 credentials: device-login secrets are NEVER backed up, NEVER restored from a snapshot.
#   Amp refresh tokens are single-use and rotate, so a restored copy is already spent and kills the login.
#   A long-lived Amp API key is enough on its own (see README).
_has_api_key() { python3 "$DIR/scripts/amp_api_keys.py" mode "$1" 2>/dev/null | grep -qx api-key; }
# Accounts: AMP_WATCH_ACCOUNTS, then config.json "accounts".
_accts=${AMP_WATCH_ACCOUNTS:-}
if [ -z "$_accts" ]; then
  _accts=$(AMP_WATCH_ROOT="$DIR" AMP_WATCH_DIR="${AMP_WATCH_DIR:-$DIR/state/amp-watch}" python3 -c "import os,sys; sys.path.insert(0, os.path.join(os.environ['AMP_WATCH_ROOT'],'scripts')); import amp_watch as aw; print(' '.join(aw.cfg_accounts()))" 2>/dev/null || true)
fi
for a in $_accts; do
  _has_api_key "$a" && continue
  [ -s "$CR/$a/data/amp/secrets.json" ] || echo "amp_watch_ensure: $a has no saved login and no API key (amp_watch.py set-api-key --account $a --from-env AMP_API_KEY_$(printf %s "$a" | tr a-z A-Z)  or  bash $DIR/scripts/amp_login.sh $a start)"
done
# 3 cron hook self-heal
TAG="# amp-watch-ensure"; SELF=$DIR/scripts/amp_watch_ensure.sh
if command -v crontab >/dev/null 2>&1 && ! crontab -l 2>/dev/null | grep -qF "$TAG"; then
  ( crontab -l 2>/dev/null; echo "@reboot /usr/bin/env bash $SELF >/dev/null 2>&1 $TAG"; echo "*/5 * * * * /usr/bin/env bash $SELF >/dev/null 2>&1 $TAG" ) | crontab - \
    && echo "amp_watch_ensure: reinstalled cron hook"
fi
# 4 supervisor
if [ -z "$up" ] && [ -x "$BIN" ]; then echo "amp_watch: supervisor down -> starting"; bash "$DIR/scripts/amp_watch_start.sh" start || rc=1; fi
# 5 login-expired: raise/clear ALERT-login-expired.<acct> from the flags the daemon sets.
[ -x "$BIN" ] && timeout 120 python3 "$DIR/scripts/amp_watch.py" login-alert-sweep >/dev/null 2>&1
ls "$ST"/login-expired.* >/dev/null 2>&1 && { echo "amp_watch: LOGIN EXPIRED: $(ls "$ST"/login-expired.* | sed 's/.*expired\.//' | tr '\n' ' ')"; rc=1; }
exit $rc
