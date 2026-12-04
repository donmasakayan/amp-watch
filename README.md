# Amp watch kit

Read [AGENTS.md](AGENTS.md) before bootstrapping a caller or account.

Amp watch is a small, local daemon that follows Amp threads for configured callers. It records thread state in SQLite, batches wake events, and keeps account credentials separate. The repository contains the watcher, shell helpers, offline fixtures, configuration examples, and a skill template.

The kit has no account names, organization names, people, machine paths, API keys, webhook keys, or live thread ids. Set those values in the ignored runtime files after installation.

## Install the kit

Set `AMP_WATCH_ROOT` to the directory that contains this repository. `HELM_ROOT` remains a deprecated compatibility alias.

```sh
export AMP_WATCH_ROOT=/workspace/amp-watch
mkdir -p "$AMP_WATCH_ROOT/state/amp-watch"
[ -e "$AMP_WATCH_ROOT/state/amp-watch/config.json" ] || cp "$AMP_WATCH_ROOT/config/config.example.json" "$AMP_WATCH_ROOT/state/amp-watch/config.json"
[ -e "$AMP_WATCH_ROOT/state/amp-watch/allowlist.json" ] || cp "$AMP_WATCH_ROOT/config/allowlist.example.json" "$AMP_WATCH_ROOT/state/amp-watch/allowlist.json"
chmod 600 "$AMP_WATCH_ROOT/state/amp-watch/config.json" "$AMP_WATCH_ROOT/state/amp-watch/allowlist.json"
```

You can run `bash "$AMP_WATCH_ROOT/scripts/amp_watch_doctor.sh" setup` for the same no-overwrite setup and then run the doctor again.

The runtime directory is ignored by Git. Keep account credential directories below `$AMP_WATCH_ROOT/.amp` or set `AMP_CRED_ROOT` to a mode-700 directory.

Run the offline checks before adding credentials:

```sh
bash "$AMP_WATCH_ROOT/scripts/amp_watch_selftest.sh"
```

The offline checks use a fake configuration and a temporary directory inside the kit. They do not run the Amp CLI, create a thread, send a wake, or contact a webhook.

Render a caller-specific skill after reviewing the configuration:

```sh
python3 "$AMP_WATCH_ROOT/scripts/render_skill.py" \
  --bot-name example-bot --root "$AMP_WATCH_ROOT" --login-slot example-bot \
  --owner-label owner --handoff-bot owner --output ./amp-watch-skill.md
```

## Configure accounts and callers

`config.json` is the policy file. The example includes only `example-bot`, `example-bot-2`, and `owner` as safe placeholders. Replace them with values for your deployment.

| Key | Meaning | Safe default |
| --- | --- | --- |
| `accounts` | Amp login slots that the watcher may use | `[]` |
| `account_defaults` | Optional per-account `orb_provider` and `default_model` values | `{}` |
| `spaces` | Optional allowlisted map of space slugs to an Amp id or URL and project | `{}` |
| `bot_logins` | Exact caller-to-account mapping | `{}` |
| `handoff_bot` | Caller that receives delivery failures and self-registration notices | `""` |
| `admin_callers` | Callers allowed to edit the allowlist or HOLD exemptions | `[]` |
| `permissions` | Ordered access rules | `[]` |
| `owner_ok` | Exact approval value for owner-only actions | `""` |
| `owner_label` | Display label for the configured owner | `"owner"` |
| `account_emails` | Sign-in labels used in local login notices | `{}` |
| `timezone` | IANA timezone for timestamps | `"UTC"` |
| `selfreg_accounts` | Accounts where `--reason` can add a thread to the allowlist | `[]` |
| `orb_provider` | Optional Amp orb provider name | `""` |
| `title_prefixes` | Optional title prefixes by caller or account | `{}` |
| `allowed_models` | Model names accepted by `start` and `continue` | `[]` |
| `default_model` | Optional model passed when `start` has no `--model` | `""` |

`account_defaults` is keyed by the slugged account name. Each entry may contain `orb_provider`, `default_model`, or both. For `start`, an explicit nonblank command-line flag wins, followed by the account entry, the global setting, and an empty value. `continue` uses only a nonblank explicit `--model` and ignores account and global `default_model` values. Blank or malformed account entries are ignored. The example leaves the global `orb_provider` and `default_model` empty, so adding no account defaults keeps existing behavior.

```json
"account_defaults": {
  "example-org": {
    "orb_provider": "workspace-test-orbs",
    "default_model": "generic/model-v1"
  }
}
```

Policy controls belong in the nested `policy` object. A top-level copy is accepted as a deprecated fallback for one migration window; when both forms exist, the nested value wins and a warning is emitted.

Each permission rule uses one caller selector and an account list:

`start` omits `--model` unless the command supplies `--model` or a resolved `default_model` is nonempty. `start --mode` keeps the existing behavior and suppresses model selection. `continue` accepts `--model` and passes it to `amp threads continue` only when the value is nonblank; the model flag is placed before `-x` or `-ox`. Orb providers apply to orb starts only. A successful send-now steer does not pass a model or provider. If steering falls back to `amp threads continue`, it keeps the explicit model. The deprecated top-level `model` key is accepted for one migration window with a warning. When `allowed_models` is nonempty, the selected model must be listed there.

```json
{
  "bot": "example-bot",
  "accounts": ["example-bot"],
  "mode": "allow"
}
```

Use `bot` for an exact name or `bot_prefix` for a prefix. Rules are evaluated in order. `allow` permits the action. `allowlist` requires a matching lane or thread id, or a self-registration reason when the account is in `selfreg_accounts`. `owner_ok_only` requires the exact value in `owner_ok`. Unknown callers and unknown modes are denied. A mapped caller cannot choose another account, including when owner approval is supplied.

Leave `permissions` and `admin_callers` empty until you have reviewed the policy. The empty configuration denies starts, continues, allowlist edits, and HOLD exemption edits.

Spaces are optional. Each key must be a lowercase slug using letters, digits, and hyphens; each value is an object with `id` and/or a complete `url`, plus an optional `project`. Supported Amp URLs use `https://ampcode.com/` or `https://www.ampcode.com/` with exactly one of `/threads/<id>`, `/spaces/<id>`, or `/space/<id>`; other paths are rejected. When both `id` and `url` are present, the id must match the URL's final path component. `start` and `continue` accept only a configured space slug, id, or URL, pass the canonical configured value to Amp, and apply the `space-<slug>` label. `space label` and `spaces label` apply that label to an existing thread:

```sh
python3 scripts/amp_watch.py space label --thread T-... --space example-space --by example-bot [--account example-bot]
```

The label command resolves the account from explicit `--account`, the local thread record, or the caller's `bot_logins` entry. A configured administrator, local subscriber, or recorded starter may label it. It calls Amp only after those local checks pass and records a successful applied label in the existing search cache. `spaces list` and `spaces threads --space example-space` search both the applied `label:space-example-space` and legacy `label:space:example-space` labels across configured accounts, merge duplicate thread ids, and are read-only; each account search requests up to 100 results. Legacy labels are recognized only for reads and are never written. There is no spaces create operation.

## API keys and login state

Create a key in the account's own Amp settings. Pass it through an environment variable and store it without printing it:

```sh
key='your-key-here'
env "$(printf 'AMP_API_KEY_%s=%s' EXAMPLE_BOT "$key")" \
  python3 "$AMP_WATCH_ROOT/scripts/amp_watch.py" set-api-key \
  --account example-bot --from-env AMP_API_KEY_EXAMPLE_BOT
unset key
```

The key resolver checks the account-specific environment variable, the local mode-600 key file, optional 1Password storage, and the device-login directory. It never prints a key. `amp_env.sh` sets one account's XDG directories and strips other account key variables.

Use the login helper when a device login is required:

```sh
bash "$AMP_WATCH_ROOT/scripts/amp_login.sh" example-bot start
bash "$AMP_WATCH_ROOT/scripts/amp_login.sh" example-bot status
```

Do not copy credential directories between machines. Device refresh data rotates during login.

Register an UpdateRoutine with the complete webhook URL after the owner saves it. `register-bot --webhook-id` derives the trailing UUID and stores both the UUID and the full URL. A UUID-only value needs `WEBHOOK_BASE`.

## Policy details

| Policy | Behavior | Safe default |
| --- | --- | --- |
| `require_send_choice` | `continue` requires exactly one of `--queue` and `--steer` when `true` | `true` |
| `send_now_enabled` | Busy-thread steering stays queued until this is `true` | `false` |
| `selfreg_min_reason_chars` | Self-registration requires a reason of at least this many characters | `12` |
| `live_tests_require_owner_ok` | `register-bot --test` requires the exact owner approval | `true` |
| `hold_exemptions_require_owner` | HOLD exemption changes require the exact owner approval | `true` |
| `child_env_keep` | Only names ending in `READONLY_URL` may preserve a database URL | `[]` |

The old `selfreg_min_reason12` policy key remains accepted as a deprecated alias. Its old boolean values map to `true → 12` and `false → 0`; use the integer `selfreg_min_reason_chars` key in new configurations.

The watcher serializes device-login Amp calls because their refresh credentials rotate. API-key calls run concurrently by default; no config change is required. Set the top-level `"amp_lock": "always"` when every call must be serialized, which restores the previous behavior. Restart the daemon after changing it because a running process holds the lock path. The `status` output shows the selected mode for each stream.

The watcher removes `NEON_*`, `DATABASE_URL`, `PG*`, and `POSTGRES*` from every Amp child environment. It also removes conventional `DB_*` and `*_DB_*` credential names as a conservative application-database safeguard; explicitly configured names ending in `READONLY_URL` are the only exceptions. It also uses a per-account mode-600 lock file, a supervisor pidfile, and a semver check for the downloaded CLI.

The watcher treats `--by` as a policy identity. It enforces the configured login mapping, but the operating system still owns process identity. Use separate system users when you need a hard boundary between callers.

`--by` is cooperative. A caller can write its own label unless your process and account controls prevent it. Keep credentials separate and review owner-only operations in your normal change process.

## Start and inspect the watcher

```sh
bash "$AMP_WATCH_ROOT/scripts/amp_watch_start.sh" start
python3 "$AMP_WATCH_ROOT/scripts/amp_watch.py" status
python3 "$AMP_WATCH_ROOT/scripts/amp_watch.py" inbox --by example-bot
```

The daemon reads each configured account with `amp top --stream-jsonl`, reconciles subscribed threads, and writes events to `state/amp-watch`. `amp_watch.py read` is read-only. `continue` always needs an explicit send choice when the policy requires one.

Workspace visibility accepts both `workspace` and `thread_workspace_shared`, which are the two values returned by Amp versions in use. `status` reports `HEALTHY` only when the daemon and heartbeat are fresh, every configured login is usable, and every account stream is connected with a recent line (within `stream_quiet_s`). Caller names use one canonical slug, so case, spaces, underscores, and hyphens identify the same caller; a re-subscription keeps the first spelling shown in the database and inbox.

The watcher can write inbox files without a webhook. When `handoff_bot` is empty, delivery failures remain in the target caller's inbox and no handoff is attempted.

## What this kit does not include

- Amp login files, API keys, webhook ids, or webhook keys.
- A provider name, organization policy, or model default.
- A live test. The selftest is offline only.
- A database write path. Read-only environment names are the only database values that can reach an Amp child.

## Release checks

Run these commands before a release:

```sh
bash scripts/amp_watch_selftest.sh
python3 -m py_compile scripts/*.py
git diff --check
```

The selftest includes checkout hygiene checks and a generic scanner canary test.
