#!/usr/bin/env python3
"""amp_watch_report.py - compact daily summary of the amp_watch structured logs (state/amp-watch/logs/YYYY-MM-DD.jsonl).
Called as `amp_watch.py report [--since 24h|--since-last] [--mark] [--json]`. Pure local computation, zero tokens, no secrets
(records are scrubbed at write time; this module only reads them)."""
import collections, datetime as dt, json, os, re

TID = re.compile(r"T-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)


def pct(vals, q):
    v = sorted(x for x in vals if x is not None)
    if not v: return None
    i = (len(v) - 1) * q; lo = int(i); hi = min(lo + 1, len(v) - 1)
    return v[lo] + (v[hi] - v[lo]) * (i - lo)


def fmt(x, nd=0, unit=""):
    return "-" if x is None else (f"{x:.{nd}f}{unit}")


def parse_since(spec, marker, now):
    """-> (start_dt, label)"""
    if spec in (None, ""): spec = "24h"
    if spec == "last":
        try:
            t = dt.datetime.fromisoformat(open(marker).read().strip())
            return t, f"since last review ({t:%b %d %H:%M})"
        except (OSError, ValueError):
            return now - dt.timedelta(hours=24), "since last review (no marker yet: using 24h)"
    m = re.fullmatch(r"(\d+)\s*([mhd])", spec.strip().lower())
    if not m: raise SystemExit(f"bad --since {spec!r}; use e.g. 24h, 3d, 90m or 'last'")
    n = int(m.group(1)); unit = {"m": "minutes", "h": "hours", "d": "days"}[m.group(2)]
    return now - dt.timedelta(**{unit: n}), f"last {spec}"


def load_records(logs_dir, start, end, timezone):
    out = []; files = 0
    d0 = start.date() - dt.timedelta(days=1); d1 = end.date()
    try: names = sorted(os.listdir(logs_dir))
    except OSError: return out, 0
    for n in names:
        m = re.fullmatch(r"(\d{4}-\d{2}-\d{2})\.jsonl", n)
        if not m or not (d0 <= dt.date.fromisoformat(m.group(1)) <= d1): continue
        files += 1
        with open(os.path.join(logs_dir, n), errors="replace") as fh:
            for line in fh:
                try: r = json.loads(line)
                except ValueError: continue
                try: t = dt.datetime.fromisoformat(r["ts"]).astimezone(timezone)
                except Exception: continue
                if start <= t <= end: r["_t"] = t; out.append(r)
    out.sort(key=lambda r: r["_t"])
    return out, files


def norm_msg(r):
    for k in ("error", "detail", "reason", "why", "text", "msg", "err", "note", "line"):
        if r.get(k):
            m = TID.sub("T-*", str(r[k]).replace("\n", " "))
            m = re.sub(r"\bw-\d{4}-\d{6}-[0-9a-f]{4}\b", "w-*", m)
            m = re.sub(r"\d+", "N", m)
            return m[:110]
    return ""


def compute(recs):
    R = {}
    ev = collections.Counter(r["event"] for r in recs); R["events"] = ev
    R["levels"] = collections.Counter(r.get("level", "info") for r in recs)
    # errors / warnings grouped
    g = collections.OrderedDict()
    for r in recs:
        if r.get("level") in ("warn", "error"):
            k = (r["level"], r["event"], norm_msg(r))
            e = g.setdefault(k, {"n": 0, "ex": r}); e["n"] += 1
    R["problems"] = sorted(g.items(), key=lambda kv: (kv[0][0] != "error", -kv[1]["n"]))
    # wakes
    W = collections.defaultdict(lambda: {"ok": 0, "failed": 0, "items": 0, "lat": [], "queue": [], "batch": [], "http": collections.Counter(), "retries": 0, "transport": collections.Counter()})
    for r in recs:
        if r["event"] == "wake":
            w = W[r.get("bot", "?")]; w["ok"] += 1; w["items"] += r.get("count", 0); w["batch"].append(r.get("count", 0))
            w["http"][r.get("http")] += 1; w["transport"][r.get("transport")] += 1; w["retries"] += r.get("retries", 0) or 0
            for it in r.get("items") or []:
                # stalled/stuck items measure idle time by design, not delivery lag: keep them out of latency stats
                if it.get("kind") not in ("stalled", "stuck", "already", "selfreg"): w["lat"].append(it.get("latency_s"))
                w["queue"].append(it.get("queue_s"))
        elif r["event"] == "wake_failed":
            w = W[r.get("bot", "?")]; w["failed"] += 1; w["http"][r.get("http")] += 1
    R["wakes"] = W
    R["handoffs"] = [r for r in recs if r["event"] == "handoff"]
    # per-thread noise
    exports = collections.Counter(); rl = collections.Counter(); coal = collections.Counter(); evs = collections.Counter(); disap = collections.Counter()
    exp_ms = []
    for r in recs:
        t = r.get("thread")
        if r["event"] == "export": exports[t] += 1; exp_ms.append(r.get("ms"))
        elif r["event"] == "export_error":
            exports[t] += 1
            if r.get("rate_limited") or re.search(r"too many (full )?reads|rate.?limit", str(r.get("error")), re.I): rl[t] += 1
        elif r["event"] == "export_coalesced": coal[t] += 1
        elif r["event"] == "event": evs[t] += 1
        elif r["event"] == "stream_disappeared": disap[t] += 1
    R["noisy"] = {"exports": exports, "rate_limited": rl, "coalesced": coal, "events": evs, "disappeared": disap}
    R["export_ms"] = exp_ms
    R["stuck"] = [r for r in recs if r["event"] == "stuck_detected" or (r["event"] == "event" and r.get("kind") == "stuck")]
    # streams
    S = collections.defaultdict(lambda: {"start": 0, "ends": collections.Counter(), "reconnecting": 0, "uptimes": []})
    for r in recs:
        a = r.get("account")
        if r["event"] == "stream_start": S[a]["start"] += 1
        elif r["event"] == "stream_end": S[a]["ends"][r.get("reason")] += 1; S[a]["uptimes"].append(r.get("uptime_s"))
        elif r["event"] == "stream_reconnecting": S[a]["reconnecting"] += 1
    R["streams"] = S
    R["stderr"] = [r for r in recs if r["event"] == "stream_stderr"]
    # reconcile
    R["reconcile"] = [r for r in recs if r["event"] == "reconcile_done"]
    # access
    A = collections.Counter()
    for r in recs:
        if r["event"] == "access_ok": A[(r.get("by"), r.get("action"), "allowed")] += 1
        elif r["event"] == "refused": A[(r.get("by"), r.get("action"), "REFUSED")] += 1
    R["access"] = A
    R["selfreg"] = [r for r in recs if r["event"] == "self_register"]
    # daemon
    R["daemon"] = {"starts": ev["daemon_start"], "stops": ev["daemon_stop"], "unclean": ev["daemon_unclean_prev_exit"], "thread_crash": ev["thread_crash"],
                   "supervisor": [r for r in recs if r["event"] == "supervisor" and r.get("level") == "warn"]}
    R["health"] = [r for r in recs if r["event"] == "health"]
    R["wal"] = [r for r in recs if r["event"] in ("wal_checkpoint", "wal_checkpoint_busy")]
    R["dedupe"] = ev["dedupe"]
    return R


def anomalies(R, hours):
    out = []
    rl = sum(R["noisy"]["rate_limited"].values())
    if rl: out.append(f"{rl} export rate-limit error(s) ('Too many full reads'). The per-thread backoff should keep this near 0; if it stays > 0, raise export_min_gap_s or find which thread (see Noisy threads).")
    p95ms = pct(R["export_ms"], .95)
    if p95ms and p95ms > 30000: out.append(f"export p95 is {p95ms / 1000:.0f}s: a few huge threads make `amp threads export` slow, and exports run on the stream/tick threads. Consider unsubscribing finished giants or moving exports to a worker pool.")
    for t, n in R["noisy"]["exports"].most_common(3):
        if n > max(20, 6 * hours): out.append(f"thread {t} exported {n} times in {hours:.0f}h (> ~6/h). Check why it keeps changing/vanishing from the stream.")
    for t, n in R["noisy"]["disappeared"].most_common(3):
        if n > 5: out.append(f"thread {t} vanished from the top stream {n} times; stream may be flapping for it.")
    for a, s in R["streams"].items():
        bad = sum(v for k, v in s["ends"].items() if k != "quiet_reconnect")
        if bad > 6: out.append(f"{a} stream dropped {bad} times ({dict(s['ends'])}). Check network or the stream-{a}.err excerpts above.")
        if s["reconnecting"] > 10: out.append(f"{a} stream reported 'reconnecting' {s['reconnecting']} times.")
    for bot, w in R["wakes"].items():
        p95 = pct(w["lat"], 0.95)
        if w["failed"]: out.append(f"{bot}: {w['failed']} failed wake attempt(s) (http {dict(w['http'])}). If persistent, re-check its webhook routine/key with `amp_watch.py bots`.")
        if p95 is not None and p95 > 180: out.append(f"{bot}: p95 wake latency {p95:.0f}s (> 3 min). Batching adds ~30-60s; more means export lag, a closed gate or a hand-off.")
        if "unwakeable" in w["transport"]: out.append(f"{bot}: wakes with no webhook (inbox-only). It is not actually being woken.")
    if R["handoffs"]: out.append(f"{len(R['handoffs'])} wake(s) were handed to the configured handoff caller; read the 'handoff' entries and fix the target routine.")
    if R["daemon"]["unclean"] or R["daemon"]["thread_crash"]: out.append(f"daemon crashed/was killed {R['daemon']['unclean']}x, thread crashes {R['daemon']['thread_crash']}x: read the error entries / daemon_out tracebacks.")
    if R["stuck"]: out.append(f"{len(R['stuck'])} stuck-thread event(s): subscribed threads silent while 'working'. Owners were woken; consider unsubscribing dead ones.")
    for r in R["reconcile"]:
        if r.get("duration_s", 0) > 450: out.append(f"a reconcile took {r['duration_s']}s (> half the 15 min interval); too many subscribed threads or slow exports."); break
    h = R["health"]
    if len(h) >= 3:
        r0, r1 = h[0], h[-1]
        if r0.get("rss_mb") and r1.get("rss_mb") and r1["rss_mb"] > 1.5 * r0["rss_mb"] and r1["rss_mb"] - r0["rss_mb"] > 30: out.append(f"RSS grew {r0['rss_mb']}->{r1['rss_mb']} MB: possible leak.")
        if r0.get("fds") and r1.get("fds") and r1["fds"] > r0["fds"] + 20: out.append(f"open fds grew {r0['fds']}->{r1['fds']}: possible fd leak.")
        if r1.get("undelivered"): out.append(f"{r1['undelivered']} undelivered outbox item(s) at last snapshot (oldest {r1.get('oldest_undelivered_s')}s).")
    if h and max((x.get("wal_kb") or 0) for x in h) > 8192: out.append("WAL exceeded 8 MB between checkpoints; check for a long-held reader.")
    if R["wal"] and any(r["event"] == "wal_checkpoint_busy" for r in R["wal"]): out.append("some WAL checkpoints were busy; harmless if rare.")
    if R["daemon"]["supervisor"]: out.append(f"{len(R['daemon']['supervisor'])} supervisor restart/watchdog line(s) (see Daemon).")
    nev = R["events"]["event"]
    if R["dedupe"] > 10 * max(nev, 1) and R["dedupe"] > 50: out.append(f"{R['dedupe']} dedupe hits vs {nev} new events: reconcile re-reads mostly unchanged threads; fine, but reconcile_s could be raised to cut export calls.")
    if not h and hours >= 2: out.append("no health snapshots in the window: the daemon was down or is running old code.")
    if not out: out.append("none: nothing unusual in this window.")
    return out


def render(R, recs, files, start, end, label):
    hours = max((end - start).total_seconds() / 3600, 0.01)
    L = []; add = L.append
    add(f"AMP WATCH REPORT  {start:%b %d %H:%M} -> {end:%b %d %H:%M} ({label}; {len(recs)} records, {files} log file(s))")
    lv = R["levels"]; add(f"levels: info {lv['info']}, warn {lv['warn']}, error {lv['error']}")
    add("\n== Events (top) ==")
    add("  " + ", ".join(f"{k} {v}" for k, v in R["events"].most_common(18)))
    add("\n== Errors & warnings (grouped) ==")
    if not R["problems"]: add("  none")
    for (lvl, evn, msg), e in R["problems"][:14]:
        ex = e["ex"]; add(f"  [{lvl.upper()}] {e['n']}x {evn}: {msg or '-'}   e.g. {ex['_t']:%H:%M:%S}" + (f" {ex['thread']}" if ex.get("thread") else "") + (f" ({ex['account']})" if ex.get("account") else ""))
    if len(R["problems"]) > 14: add(f"  ... {len(R['problems']) - 14} more groups")
    for r in R["stderr"][-3:]: add(f"  stream stderr {r.get('account')} {r['_t']:%H:%M}: {str(r.get('text'))[:160].replace(chr(10), ' | ')}")
    add("\n== Wakes per bot ==  (latency = Amp state change -> wake delivered; queue = event detected -> delivered)")
    if not R["wakes"]: add("  none")
    for bot, w in sorted(R["wakes"].items(), key=lambda kv: -kv[1]["ok"]):
        add(f"  {bot:<27} wakes {w['ok']:>3} (items {w['items']}, max batch {max(w['batch'] or [0])}) failed {w['failed']} retries {w['retries']} "
            f"lat p50 {fmt(pct(w['lat'], .5), 0, 's')} p95 {fmt(pct(w['lat'], .95), 0, 's')}  queue p50 {fmt(pct(w['queue'], .5), 0, 's')}  http {dict(w['http'])}")
    if R["handoffs"]: add(f"  handed to handoff caller: {len(R['handoffs'])} (" + "; ".join(f"{r.get('for_bot')}: {str(r.get('why'))[:60]}" for r in R["handoffs"][:3]) + ")")
    n = R["noisy"]
    add("\n== Noisy / rate-limited threads ==")
    rows = []
    for t, c in n["exports"].most_common(5):
        rows.append(f"  {t}  exports {c}, rate-limited {n['rate_limited'][t]}, coalesced {n['coalesced'][t]}, vanished {n['disappeared'][t]}, events {n['events'][t]}")
    add("\n".join(rows) if rows else "  none")
    add(f"  exports total {sum(n['exports'].values())}, rate-limited {sum(n['rate_limited'].values())}, coalesced triggers {sum(n['coalesced'].values())}, dedupe hits {R['dedupe']}, export ms p50/p95 {fmt(pct(R['export_ms'], .5), 0)}/{fmt(pct(R['export_ms'], .95), 0)}")
    add("\n== Stuck threads ==")
    if not R["stuck"]: add("  none")
    for r in R["stuck"][:6]: add(f"  {r['_t']:%H:%M} {r.get('thread')} ({r.get('account')}) {str(r.get('line') or '')[:90]}")
    add("\n== Streams ==")
    for a, s in sorted(R["streams"].items(), key=lambda kv: str(kv[0])):
        ups = [u for u in s["uptimes"] if u is not None]
        add(f"  {a:<9} connects {s['start']}, ends {dict(s['ends']) or '{}'}, 'reconnecting' {s['reconnecting']}, uptime p50 {fmt(pct(ups, .5), 0, 's')}")
    if not R["streams"]: add("  no stream activity logged")
    rc = R["reconcile"]
    add("\n== Reconcile ==")
    if rc: add(f"  runs {len(rc)}, checked/run avg {sum(r.get('checked', 0) for r in rc) / len(rc):.0f}, duration avg {sum(r.get('duration_s', 0) for r in rc) / len(rc):.1f}s max {max(r.get('duration_s', 0) for r in rc):.1f}s, "
               f"new events {sum(r.get('new_events', 0) or 0 for r in rc)}, errors {sum(r.get('errors', 0) or 0 for r in rc)}, rate-limited {sum(r.get('rate_limited', 0) or 0 for r in rc)}, coalesced {sum(r.get('coalesced', 0) or 0 for r in rc)}")
    else: add("  none logged")
    add("\n== Access decisions ==")
    add("  " + (", ".join(f"{b} {a} {v}: {c}" for (b, a, v), c in sorted(R["access"].items(), key=lambda kv: str(kv[0]))) or "none"))
    sr = R.get("selfreg") or []
    add(f"  self-registrations (FYI to handoff caller): {len(sr)}")
    for r in sr[:8]: add(f"    {r['_t']:%H:%M} {r.get('by')} {r.get('action')} {r.get('thread')}: {str(r.get('reason') or '')[:90]}")
    d = R["daemon"]
    add("\n== Daemon ==")
    add(f"  starts {d['starts']}, stops {d['stops']}, unclean exits {d['unclean']}, thread crashes {d['thread_crash']}, supervisor warnings {len(d['supervisor'])}")
    for r in d["supervisor"][-3:]: add(f"    {r['_t']:%H:%M:%S} {r.get('msg')}")
    add("\n== Resources (hourly health) ==")
    h = R["health"]
    if h:
        def col(k): return [x.get(k) for x in h if x.get(k) is not None]
        for k, lab in (("rss_mb", "RSS MB"), ("fds", "open fds"), ("db_kb", "DB KB"), ("wal_kb", "WAL KB"), ("subs", "subscriptions"), ("open_threads", "open threads"), ("undelivered", "undelivered")):
            v = col(k)
            if v: add(f"  {lab:<14} first {v[0]}  last {v[-1]}  max {max(v)}   ({len(v)} snapshots)")
    else: add("  no health snapshots in window")
    wk = [r for r in R["wal"]]
    if wk: add(f"  WAL checkpoints logged: {len(wk)} (last: {wk[-1].get('reason')}, {wk[-1].get('wal_before_kb')} -> {wk[-1].get('wal_after_kb')} KB)")
    add("\n== Anomalies / suggestions ==")
    for a in anomalies(R, hours): add(f"  - {a}")
    return "\n".join(L)


def run(a, STATE, timezone):
    now = dt.datetime.now(timezone); marker = os.path.join(STATE, "last-review")
    spec = "last" if getattr(a, "since_last", False) else a.since
    start, label = parse_since(spec, marker, now)
    recs, files = load_records(os.path.join(STATE, "logs"), start, now, timezone)
    R = compute(recs)
    if getattr(a, "json", False):
        j = {"window": [start.isoformat(), now.isoformat()], "records": len(recs), "events": dict(R["events"]), "levels": dict(R["levels"]),
             "anomalies": anomalies(R, max((now - start).total_seconds() / 3600, 0.01)),
             "wakes": {b: {"ok": w["ok"], "failed": w["failed"], "p50": pct(w["lat"], .5), "p95": pct(w["lat"], .95)} for b, w in R["wakes"].items()}}
        print(json.dumps(j, indent=1))
    else:
        print(render(R, recs, files, start, now, label))
    if getattr(a, "mark", False):
        tmp = marker + ".tmp"; open(tmp, "w").write(now.isoformat(timespec="seconds")); os.replace(tmp, marker)
        print(f"\n(marked: next --since-last starts at {now:%b %d %H:%M})")
    return 0
