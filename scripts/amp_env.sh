# source: amp_env.sh <acct>  -> sets per-account Amp dirs and AMP_API_KEY when a long-lived key is available.
# Credentials live in ${AMP_CRED_ROOT:-$AMP_WATCH_ROOT/.amp}/<acct>/ (700/600).
# Key resolve order (see scripts/amp_api_keys.py): $AMP_API_KEY_<ACCT> env, then .amp-api-keys.local.json,
# then 1Password if configured, else the device login in the XDG dirs. AMP_API_KEY takes precedence over a saved device login.
# Never echo the key. Do not source this file under `set -x` (xtrace would leak it); this script turns xtrace off around the assignment.
A=${1:?acct}
_AMP_ENV_DIR=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
_AMP_ROOT=${AMP_WATCH_ROOT:-${HELM_ROOT:-$(CDPATH= cd -- "$_AMP_ENV_DIR/.." && pwd)}}
R=${AMP_CRED_ROOT:-$_AMP_ROOT/.amp}/$A
export XDG_DATA_HOME=$R/data XDG_CONFIG_HOME=$R/config XDG_STATE_HOME=$R/state XDG_CACHE_HOME=$R/cache
# Prefer AMP_BIN's directory, then ~/.local/bin, then PATH
if [ -n "${AMP_BIN:-}" ]; then
  export PATH="$(dirname -- "$AMP_BIN"):$PATH"
  export AMP_HOME="${AMP_HOME:-$(dirname -- "$(dirname -- "$AMP_BIN")")}"
else
  export PATH="$HOME/.local/bin:$PATH"
fi
# Sourced: do not unset the caller's AMP_API_KEY_* vars. Only set AMP_API_KEY for this account.
{ set +x; } 2>/dev/null
unset AMP_API_KEY
_k=$(AMP_EMIT_API_KEY=1 python3 "$_AMP_ENV_DIR/amp_api_keys.py" resolve "$A" 2>/dev/null || true)
if [ -n "${_k:-}" ]; then
  export AMP_API_KEY="$_k"
else
  unset AMP_API_KEY
fi
unset _k _AMP_ENV_DIR _AMP_ROOT
