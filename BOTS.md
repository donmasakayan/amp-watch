# Amp watcher: caller routine template

This file is a generic example. Replace `<root>`, `<caller>`, and `<thread>` with values from your local configuration. The watcher keeps one stream per configured Amp account and wakes the subscribed caller through its webhook or inbox file.

```sh
cd <root>

# Start work only after the configured policy permits the caller and account.
python3 scripts/amp_watch.py start \
  --by <caller> --account <account> --prompt-file <prompt-file> \
  --title "<short title>" --reason "<why this thread and what goal>"

# Continue a followed thread. Choose exactly one delivery mode when policy requires it.
python3 scripts/amp_watch.py continue \
  --by <caller> --thread <thread> --prompt-file <prompt-file> --queue
# Use --steer for a correction or context that must reach work in progress.
```

When a wake arrives, run the inbox command first. Read the full thread when the preview is insufficient, carry out the requested work, and acknowledge the inbox after handling the item:

```sh
python3 scripts/amp_watch.py inbox --by <caller>
python3 scripts/amp_watch.py read --thread <thread> --by <caller>
# act on the thread and report the result
python3 scripts/amp_watch.py inbox --by <caller> --ack
```

`status` shows daemon, login, stream, and subscription health. `HEALTHY` requires a fresh daemon heartbeat and a connected stream with a recent line for every configured account. Keep API keys and login files local and out of prompts, logs, and messages. The offline selftest does not contact Amp or send wakes.
