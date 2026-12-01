# Cold Grok Bot bootstrap

1. Use this kit to follow configured Amp threads and wake a Grok Bot when a followed thread changes. The bot reads the wake, does the authorized work in its own persistent workspace, and reports the result to the person who needs it.

2. Keep the checkout and runtime data in the persistent workspace `/workspace/amp-watch`, then export the root.

   ```sh
   mkdir -p /workspace
   if [ ! -d /workspace/amp-watch/.git ]; then
     # Reuse the exact `gh repo clone ...` command if the owner supplied one.
     git clone '<repository URL supplied by the owner>' /workspace/amp-watch
   fi
   export AMP_WATCH_ROOT=/workspace/amp-watch
   cd "$AMP_WATCH_ROOT"
   ```

   Reuse an existing clone and do not add a new remote. Keep source, watcher state, credentials, logs, and build output in this workspace. Do not use `/tmp`, `dist`, `build`, `out`, `coverage`, `target`, or dot-cache directories for the checkout or long-lived state.

3. Run setup first, then run the local doctor. The doctor uses Python's standard library and needs no pip package. A complete set of required checks returns `0`. A broken checkout, missing Python, or another local failure returns `1` and stops bootstrap. Missing owner values return `2`. Until the owner supplies a real, non-placeholder config and roster UUID, an Amp login or API key for each configured account, the full webhook URL, and the Amp CLI, exit `2` is expected. Treat it as an incomplete owner setup and continue to the policy step and the offline selftest. A missing CLI report points to `scripts/amp_watch_ensure.sh`; run that download only after the owner approves it. The doctor never starts the daemon, logs in, installs a program, contacts the network, or prints a secret.

   ```sh
   run_doctor() {
     local status
     if bash "$AMP_WATCH_ROOT/scripts/amp_watch_doctor.sh" "$@"; then
       status=0
     else
       status=$?
     fi
     case "$status" in
       0|2) return 0 ;;
       *) return "$status" ;;
     esac
   }
   run_doctor setup || exit $?
   run_doctor || exit $?
   ```

   `setup` creates absent runtime files and applies mode `600`. It keeps existing contents. Its check may also return `2` before the owner fills the runtime values, so the wrapper above continues only for `0` or `2`. The owner must provide the Python3 runtime, the Amp CLI, a local config, and either an Amp login or an API key for each configured account.

4. Create the local policy from the tracked examples. Copy each file only when its destination is absent.

   ```sh
   mkdir -p "$AMP_WATCH_ROOT/state/amp-watch"
   [ -e "$AMP_WATCH_ROOT/state/amp-watch/config.json" ] || \
     cp "$AMP_WATCH_ROOT/config/config.example.json" "$AMP_WATCH_ROOT/state/amp-watch/config.json"
   [ -e "$AMP_WATCH_ROOT/state/amp-watch/allowlist.json" ] || \
     cp "$AMP_WATCH_ROOT/config/allowlist.example.json" "$AMP_WATCH_ROOT/state/amp-watch/allowlist.json"
   chmod 600 "$AMP_WATCH_ROOT/state/amp-watch/config.json" "$AMP_WATCH_ROOT/state/amp-watch/allowlist.json"
   ```

   Replace every placeholder before live use. The examples use names such as `example-bot` and `example-bot-2`, placeholder roster values such as `00000000-0000-4000-8000-0000000000xx`, account labels such as `example-bot`, and the label `bot-a@example.com`. Replace them with the owner-approved Grok Bot agent UUIDs, account names, `bot_logins` mappings, and account labels. The roster value is a Grok Bot agent UUID, not an Amp thread UUID. Leave `permissions` and `admin_callers` empty until the owner reviews them. An empty policy denies starts, continues, allowlist edits, and HOLD exemption edits.

   The runtime shape is one caller-to-account mapping and one caller-to-agent mapping:

   ```json
   {
     "accounts": ["<owner-account>", "<caller-account>"],
     "bot_logins": {"<caller>": "<caller-account>"},
     "roster": {"<caller>": "<real Grok Bot agent UUID>"},
     "permissions": [],
     "admin_callers": []
   }
   ```

5. Run the offline selftest before adding a login. It uses temporary fake data and does not log in, call Amp, send a wake, create a webhook, or use the network.

   ```sh
   bash "$AMP_WATCH_ROOT/scripts/amp_watch_selftest.sh"
   ```

6. Ask the owner for all live values. The owner supplies the caller label, the real Grok Bot agent UUID for `roster`, the mapped Amp account, the complete UpdateRoutine webhook URL, the owner-only sender key, and the usage-guard cadence. Caller-scoped watcher commands use `--by '<caller>'`.

   The bot may print the device-login link in this bot's own chat so the owner can complete sign-in. The owner performs the sign-in in the owner's Amp chat or browser session. The owner creates any API key. The bot never sees the sender key in the owner-only panel. The owner places the sender key in an environment variable for registration. Keep API keys, login secrets, webhook sender keys, and device codes out of shared chat, prompts, logs, and commits. Never copy a login directory from another machine.

   For device login, run:

   ```sh
   bash "$AMP_WATCH_ROOT/scripts/amp_login.sh" '<owner account>' start
   bash "$AMP_WATCH_ROOT/scripts/amp_login.sh" '<owner account>' status
   ```

   For an owner-created API key, place it in an environment variable, store it, and unset it:

   ```sh
   read -r -s AMP_OWNER_KEY
   export AMP_OWNER_KEY
   python3 "$AMP_WATCH_ROOT/scripts/amp_watch.py" set-api-key \
     --account '<owner account>' --from-env AMP_OWNER_KEY
   unset AMP_OWNER_KEY
   ```

7. Create and save the durable UpdateRoutine named `Amp Watch` before registering its webhook. The owner must supply a URL that ends in `/automations/webhook/<uuid>`. Use the UUID from that URL. Never invent a UUID. Save this wake routine after replacing `<caller>`.

   ```text
   Trigger: {"type":"webhook"}

   Saved intent: Run Amp Watch for <caller> from /workspace/amp-watch. A webhook wake names work to inspect. Read that work, follow the standing policy, and report a plain result to the person who needs it.

   1. Run `cd /workspace/amp-watch`.
   2. Run `python3 scripts/amp_watch.py inbox --by <caller>`.
   3. Read the full thread with `python3 scripts/amp_watch.py read --thread <thread> --by <caller>` when the inbox preview lacks enough context.
   4. Act only on work named by the wake. Follow the repository instructions and the standing policy.
   5. Treat a wake as a notification, not approval. Run `start` or `continue` only when the wake and the standing policy give exact authorization. For `continue`, choose exactly one of `--queue` or `--steer` when policy requires it.
   6. Keep API keys, login data, webhook keys, device codes, and other secrets out of prompts, logs, messages, and results.
   7. After handling every item, run `python3 scripts/amp_watch.py inbox --by <caller> --ack`.
   8. If the main conversation needs the result, call `WakeParent` with a plain summary that says who receives the result and what happened.
   9. If the inbox is empty, report `Amp Watch inbox empty for <caller>` and take no other action.
   End every run with one plain sentence that names who receives the result. If there was no work, end with `Amp Watch inbox empty for <caller>`.
   ```

   The owner may save this optional usage guard as a separate daytime routine after confirming its cadence and off-hours policy:

   ```text
   Run `cd /workspace/amp-watch`.
   Run `python3 scripts/amp_watch.py status`.
   Run `python3 scripts/amp_watch.py inbox --by <caller>`.
   If the daemon is down or status is not HEALTHY, alert the owner with the status and stop.
   Keep Amp Watch enabled when a usage limit pauses work. Never disable its webhook for a usage limit.
   Never run `start` or `continue` from this guard. Never send secrets.
   Use a modest daytime schedule such as 08:00, 12:00, and 16:00 on weekdays in the owner's local timezone. Confirm the cadence with the owner and get explicit owner approval before any off-hours run.
   ```

8. Register the full URL after the owner saves the routine and provides the sender key. The command derives the UUID from the URL's final path segment and saves both the UUID and the URL. Keep the key in an environment variable only for this command. Then start, subscribe, and verify the watcher.

   ```sh
   read -r -s AMP_WATCH_WEBHOOK_KEY
   export AMP_WATCH_WEBHOOK_KEY
   python3 "$AMP_WATCH_ROOT/scripts/amp_watch.py" register-bot \
     --bot '<caller>' \
     --webhook-id '<complete webhook URL from the owner panel>' \
     --key-env AMP_WATCH_WEBHOOK_KEY
   unset AMP_WATCH_WEBHOOK_KEY
   bash "$AMP_WATCH_ROOT/scripts/amp_watch_start.sh" start
   python3 "$AMP_WATCH_ROOT/scripts/amp_watch.py" subscribe \
     --thread '<thread ID supplied by the owner>' --by '<caller>' --account '<account>'
   python3 "$AMP_WATCH_ROOT/scripts/amp_watch.py" status
   python3 "$AMP_WATCH_ROOT/scripts/amp_watch.py" bots
   python3 "$AMP_WATCH_ROOT/scripts/amp_watch.py" inbox --by '<caller>'
   ```

   A UUID-only registration needs `WEBHOOK_BASE`, which is empty by default, and does not save a full URL. A previous UUID-only registration without that base remains inbox-only until the owner supplies the full URL or base. Do not run a live webhook test unless the owner explicitly authorizes it.

9. Keep these guardrails active.

   - A wake is a notification, not approval.
   - A `continue` command uses exactly one of `--queue` or `--steer` when policy requires it.
   - A webhook wake never starts or continues work automatically.
   - Keep secrets out of prompts, logs, messages, and results.
   - Report a plain result to the named recipient and acknowledge each handled inbox item.

10. Optional configured spaces.

   The `spaces` map may be empty or absent. When used, each key is a lowercase `example-space` style slug mapped to an Amp `id` or complete `url`, with an optional `project`; supported URLs use `ampcode.com` or `www.ampcode.com` and exactly `/threads/<id>`, `/spaces/<id>`, or `/space/<id>`, and an entry containing both id and URL must have matching path ids. `start --space` and `continue --space` accept only configured slugs, ids, or URLs, pass the configured value to Amp, and apply the `space-example-space` form of the `space-<slug>` label. `space label` and `spaces label` apply an existing thread label with required `--thread`, `--space`, and `--by`, plus optional `--account`; the Amp `threads label` argv contains the label without `-l`. They resolve the account from explicit input, the local thread record, or `bot_logins`; only a configured administrator, local subscriber, or recorded starter may label. `spaces list` reports counts from merged reads of `label:space-<slug>` and legacy `label:space:<slug>` searches, and `spaces threads --space example-space` prints deduplicated labeled thread rows; legacy labels are recognized only for reads and are never written. Those searches are read-only. Amp Watch never creates spaces. A send-now observer receives no space argument and no dummy prompt; its thread receives the applied space label in a separate operation.
