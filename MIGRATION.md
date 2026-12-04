# Migration to the generic kit

This release removes deployment-specific defaults from the tracked tree. Existing runtime data stays outside Git under `state/amp-watch` and `.amp`.

## Configuration schema

Before this release, policy came from fixed account names, fixed caller names, and a free-text approval field. The new schema stores all policy in `config.json`:

| Before | After |
| --- | --- |
| Fixed account list | `accounts` |
| Fixed caller-to-account rules | `bot_logins` |
| Fixed escalation caller | `handoff_bot` |
| Fixed administrators | `admin_callers` |
| Branches in source code | Ordered `permissions` |
| Free-text override | Exact `owner_ok` |
| Fixed sign-in labels | `account_emails` |
| Fixed date zone | `timezone`, default `UTC` |
| Per-account orb/model settings | Optional `account_defaults` map |
| Implicit self-registration | `selfreg_accounts`, default `[]` |
| Pinned model | `allowed_models` and optional `default_model` |
| Database pass-through | `policy.child_env_keep`, read-only names only |
| Amp call serialization | Top-level `amp_lock`, default `"auto"` |
| Optional Amp spaces | `spaces`, a lowercase slug map to configured id/URL and optional project |

Each permission entry has `bot` or `bot_prefix`, an `accounts` list, and a `mode`. Valid modes are `allow`, `allowlist`, and `owner_ok_only`. The watcher evaluates entries in order. Unknown callers and unknown modes fail closed.

`amp_lock` is top-level and optional; the existing default is `"auto"`, which serializes device-login calls and allows API-key calls to overlap. Set it to `"always"` to restore serialization for every Amp call. Restart the daemon after changing it because a running process holds the lock path.

The effective schema can be reviewed as one small document:

```json
{
  "accounts": ["example-bot", "example-bot-2"],
  "amp_lock": "auto",
  "bot_logins": {"example-bot": "example-bot", "example-bot-2": "example-bot-2"},
  "handoff_bot": "",
  "owner_label": "Owner",
  "owner_ok": "",
  "account_emails": {"example-bot": "bot-a@example.com"},
  "timezone": "UTC",
  "orb_provider": "",
  "allowed_models": [],
  "default_model": "",
  "selfreg_accounts": [],
  "admin_callers": [],
  "permissions": [],
  "policy": {
    "require_send_choice": true,
    "send_now_enabled": false,
    "selfreg_min_reason_chars": 12,
    "live_tests_require_owner_ok": true,
    "hold_exemptions_require_owner": true,
    "child_env_keep": []
  }
}
```

The old-to-new key mapping is: account roster → `accounts`; caller login mapping → `bot_logins`; escalation target → `handoff_bot`; administrator list → `admin_callers`; owner display name → `owner_label`; account labels → `account_emails`; zone → `timezone`; orb selection → `orb_provider`; model restrictions → `allowed_models` and `default_model`; registration scope → `selfreg_accounts`; and send/HOLD/live-test controls → the six nested `policy` keys shown above. Policy keys belong under `policy`; a duplicated top-level key is accepted as a deprecated fallback, warns, and loses to the nested value.

## Compatibility aliases

`HELM_ROOT` remains an environment alias for one release. Set `AMP_WATCH_ROOT` in new deployments. The alias has no effect when `AMP_WATCH_ROOT` is set.

The old `policy.selfreg_min_reason12` and top-level `selfreg_min_reason12` settings remain accepted as deprecated aliases. Their boolean values map to integer `selfreg_min_reason_chars` values (`true` becomes `12`, `false` becomes `0`). The new setting is an integer and defaults to `12`.

The old top-level `model` key remains accepted as a deprecated alias for `default_model` and emits a warning. `default_model` supplies a model for `start` when `--model` is omitted. `continue` uses only a nonblank explicit `--model` and ignores account and global default models. `allowed_models` restricts every selected model. Caller identities use one slug for case, spaces, underscores, and hyphens across mappings, permissions, exemptions, and subscriptions.

`account_defaults` is optional. Add a slugged account map with `orb_provider` and/or `default_model` when `start` needs a different default. Leave it empty to keep the prior global and command-line behavior unchanged. `continue` still accepts an explicit `--model` and does not read `account_defaults.default_model`.

The optional `spaces` map is validated locally. Missing or empty `spaces` is valid. A space entry must contain an id or URL; supported complete URLs use `ampcode.com` or `www.ampcode.com` with `/threads/<id>`, `/spaces/<id>`, or `/space/<id>`, and other paths are rejected. If both id and URL are present, the id must match the URL path id. `start --space` and `continue --space` resolve only configured slugs, ids, or URLs, pass the configured canonical value to Amp, and apply the `space-<slug>` label. Use `space label` or `spaces label` with `--thread`, `--space`, and `--by` to apply that label to an existing thread. The command accepts an optional `--account`, otherwise it uses the local thread account and then the caller's `bot_logins` mapping. A configured administrator, local subscriber, or recorded starter may label a thread. Use read-only `spaces list` for counts or `spaces threads --space example-space` for labeled thread rows; each account search requests up to 100 results. These searches read both `label:space-<slug>` and legacy `label:space:<slug>` and merge duplicate ids; legacy labels are recognized only for reads and are never written. Spaces are never created by Amp Watch.

The old template filenames are removed. Copy `config/config.example.json` and `config/allowlist.example.json` into the ignored runtime directory.

## Upgrade steps

1. Stop the watcher with `scripts/amp_watch_start.sh stop`.
2. Back up `state/amp-watch/config.json`, `state/amp-watch/allowlist.json`, and the account credential directory.
3. Create the new files from the example files.
4. Move account names, caller mappings, owner approval, and email labels into the new keys.
5. Add ordered permission entries and administrator callers. Keep them empty until reviewed.
6. Run `bash scripts/amp_watch_selftest.sh`.
7. Start the watcher and inspect `python3 scripts/amp_watch.py status`.

The database schema remains compatible. The watcher adds missing columns on open and keeps existing subscriptions, events, outbox rows, and login markers. A configuration error produces a refusal message. It does not invent a default account, caller, model, owner, or administrator.

## Release compatibility

The next release may remove the root alias. Keep that name only in a short migration window. New code and automation must use `AMP_WATCH_ROOT`, `owner_ok`, and `--owner-ok`.
