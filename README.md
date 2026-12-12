# Alert engine

A Go service for the Twelve Data backend hackathon: users describe market events as rules, the engine watches the market and notifies each user exactly once per firing.

## Run

The same flags as the live instance (journal store, fsync every 5 ms), on plain HTTP:

```bash
cp .env.example .env        # set TD_API_KEY
go build -o events . && ./events serve --addr :8080 --db events.db --store journal --journal journal --journal-sync-every 5ms
```

The live instance (`deploy/deb/events.service`) runs exactly this, plus built-in HTTPS:

```bash
/usr/bin/events serve --addr :443 --http-addr :80 --tls-host <host> --tls-dir /var/lib/events/certs \
  --db /var/lib/events/events.db --store journal --journal /var/lib/events/journal --journal-sync-every 5ms --pprof localhost:6060
```

Flags: `--addr` (HTTP, default `:8080`), `--db` (SQLite file), `--store` (`sqlite`, the default, or `journal`; see "Storage"), `--journal`, `--segment-size`, `--journal-sync-every` and `--journal-preallocate` (see "Storage"; journal directory, default `journal/` next to `--db`, and segment size, default 64 MiB), `--pprof` (default `localhost:6060`, empty disables), `--feed` (WebSocket URL; default Twelve Data with `TD_API_KEY`, `off` disables), `--tls-host`, `--tls-dir`, `--http-addr` (built-in HTTPS, see Deploy). The API description is served at `GET /openapi.json`, with Swagger UI over it at `/swagger`.

Deploy: `deploy/deploy.sh root@<ip> <host> [sqlite|journal]` builds a `.deb` (`deploy/build-deb.sh`: static binary, systemd unit, `events` system user) and installs it on a Debian/Ubuntu host. The service has `Restart=always`, so `kill -9` brings it back in about a second. The engine terminates TLS itself: `serve --tls-host <host>` gets a Let's Encrypt certificate (TLS-ALPN or HTTP-01 on `--http-addr :80`, which otherwise redirects to HTTPS) and keeps it in `--tls-dir` (`/var/lib/events/certs`), so restarts reuse it. Host, store and `TD_API_KEY` live in `/etc/events/env`; the key is copied from the local `.env` on the first deploy, and `WIPE=1` gives the empty start a store switch needs. `deploy/host-setup.sh` hardens and tunes a fresh host once: package upgrade, ufw (22/80/443 only), key-only SSH, fail2ban, BBR + `fq`, performance CPU governor, shallow C-states, no I/O scheduler on the SSDs. The live instance runs on a dedicated server (i7-7700, datacenter SATA SSDs with power-loss protection, so the journal fsync is cheap).

Tests: `go test -race ./...`. Public evals: `python3 run_evals.py --url http://localhost:8080` (from the task repository's `evals/`).

## Levels

Status is filled in from real runs of the public evals and the tests in this repository.

| Level | Status |
| --- | --- |
| 1. Daily data (REST rules, `all`/`any`, backtest) | done: public evals level 1 10/10, every case passes (D01-D13, F01-F03) |
| 2. Stream (WebSocket prices, one alert per crossing) | done: public evals level 2 15/15 on the live feed |
| 3. Restart (`kill -9`, rules kept, no repeats, stream back within 30 s) | done: public evals level 3 15/15 after `kill -9`, with either store; a kill harness (thousands of alerts, 10 kills at 0.3-1.5 s intervals) finds no lost or repeated alert |
| 4. Indicators on the stream | done: sma, ema, rsi, macd, bbands, roc from tick-built candles; within 0.015% of the API on 5min BTC/USD and EUR/USD (golden fixtures in `app/market/testdata`) |
| 5. Stream at scale | load-tested: 100k rules on 10k symbols at 50k ticks/s with 5,000-alert storms, alert latency max under 0.5 s, memory flat (see "Stream at scale"); with `--store journal` the live server takes 29k single-tick `/eval/ticks` requests/s (see "Storage") |
| 6. Fundamentals | done: backtest (public F01-F03 3/3) and live daily rules with `field` operands |
| 7. Credit budget under load | done: live daily rules polled once per symbol after each daily close, `/time_series` and indicators batched 120 symbols per credit, one process-wide credit budget (590/min, 40 reserved for interactive work, follows `Api-Credits-Left`, waits for the next minute on `429`) |
| 8. News and earnings | done: earnings through `field` on live daily rules (e.g. `earnings.earnings.0.surprise_prc`); a `news` operand fires once per press release published after the rule was created, polled from `/press_releases` |
| 9. UI | done: `GET /` lists active rules with a 30-day backtest and shows fired alerts live; a dialog builds a rule as a readable sentence (grouped templates, nested all/any, JSON mode); `/swagger` serves Swagger UI over `/openapi.json` |

## Rules

A rule is `{name, symbols, condition}`; the condition is `all`, `any` or a comparison `left op right`, nested up to 16 levels. Operands are `value`, `price`, `indicator`, `field` and `news`; operators are `gt`, `gte`, `lt`, `lte`, `crosses_above`, `crosses_below`. The condition is evaluated independently for each symbol of the rule. See `/openapi.json` (or `/swagger`) for the full schema.

A rule is a **stream** rule unless it uses a daily indicator (`1day` or longer) or a `field`; those are **daily** rules. A rule with a `news` operand is a **news** rule. Mixing intraday indicators with daily data in one rule is rejected with a `400` that says to create two rules. Every `400` is `{"error": "<json path>: <what to fix>"}`, for example `condition.all[1].left.indicator.interval: unsupported interval "13min" (supported: ...)`; unknown routes and methods answer JSON `404`/`405` too. Symbols are kept as sent and matched to the feed ignoring case (`eur/usd` gets `EUR/USD` ticks, and mixed-case Twelve Data symbols such as `SUPERf/USD` work); `EVAL:` names are matched exactly.

A multi-line indicator picks its line with `output` (`macd`, `macd_signal`, `macd_hist`; `upper_band`, `middle_band`, `lower_band`); without it `macd` uses `macd` and `bbands` uses `upper_band`, the first line, as the task specifies. For other API indicators with several lines (`stoch`, `aroon`, ...) `output` is required. Until an `EVAL:` indicator has enough candles every comparison with it is false (as in TA-Lib, `macd` has all three lines from candle slow+signal-1, 34 with the defaults); for a real symbol whose warm-up has not arrived yet (after a restart) the comparison is unknown and the rule's edge state is left as it was, so a rule that had fired cannot fire again just because its indicator was briefly missing.

Indicator parameters are never silently dropped. On daily rules every parameter goes to the Twelve Data API as given, strings included (`series_type`, `ma_type`); request keys such as `symbol` or `outputsize` are rejected. On intraday intervals only what the engine computes is accepted (`time_period`, `sd`, the macd periods, `series_type: close`); anything else is a `400`. A `field` may name any endpoint (`statistics`, `earnings`, `quote`, ...); an endpoint or path the API does not have makes the comparison false.

Adding an operand is one new type implementing `Operand` plus one entry in `operandParsers` (`app/rule/operand.go`); adding an operator is one entry in `opNames` and a case in `Compare.eval`.

## Indicators on the stream

The engine builds UTC-aligned candles per (symbol, interval) from ticks; a candle closes when the first tick of a later interval arrives, so for `EVAL:` symbols time is driven only by tick timestamps. An `EVAL:` symbol builds candles at every intraday interval from its first tick, with or without rules (and persists them), so an indicator rule created later sees the same history as a reference that kept every tick. On every tick the engine first closes a finished candle and pushes its close into the indicator calculators, then evaluates the rules with `price` = this tick, so an indicator value changes exactly when its candle closes. Calculators are shared per indicator spec and refcounted. Formulas follow the Twelve Data API (TA-Lib): Wilder RSI seeded with an SMA, EMA seeded with an SMA, MACD with TA-Lib seeding, population standard deviation for Bollinger bands. Adding an indicator is one type plus one registry entry in `app/market/calc.go`.

## How rules are found for a tick

Rules are indexed by symbol. The engine has one shard goroutine per CPU; a symbol is hashed to a shard, and that shard exclusively owns the state of its symbols: the last price and a list of rule *slots* (one slot per rule and symbol, holding the rule's edge state). A tick is sent to the shard of its symbol and evaluated against only that symbol's slots, with no locks on the tick path. Rule creation and deletion travel on the same channel as ticks, so a rule sees exactly the ticks that arrive after it was added. WebSocket ticks and `POST /eval/ticks` ticks enter through the same `Engine.Ingest`.

The WebSocket worker subscribes to the symbols of active stream rules (reference-counted, so many rules on one symbol cost one subscription), re-subscribes after reconnect and sends heartbeats. `EVAL:` symbols never reach the WebSocket. When the last rule on a symbol is deleted, the symbol is unsubscribed and its shard state (price, candles, indicators) is released; a real symbol without rules keeps no state at all.

Symbols the server refuses in `subscribe-status` (`fails`, e.g. "You are not authorized to access XLON data" for exchanges outside the plan) are logged with a running count and retried with backoff (1 minute doubling to 30). A probe with 304 symbols on our key subscribed 142 and refused 162, all for exchange entitlements. A later probe with 1,372 crypto and forex pairs found the plan's cap: about 500 symbols per key are accepted, the rest are refused with "no credits are left to subscribe to any new symbols". The engine itself has no such limit (the load test runs 10,000 symbols through the same worker against a simulated server); on this key the live stream covers at most about 500 symbols at once, and refused symbols keep being retried with the backoff above, so they get in once other subscriptions are released.

## Stream at scale

A shard handles every message already queued before it commits, so one commit covers the alerts of many ticks; the busier the stream, the larger the batches. With SQLite one committer goroutine merges the pending writes of all shards into one transaction; with the journal every shard encodes and commits its own batch and the journal's writer puts concurrent commits under one fsync (see "Storage"). A rule's state is written only when it changes. For WebSocket events `triggered_at` is the moment the event arrived: the feed `timestamp` is the minute the price belongs to, not the moment of the price, and the organizers measure level 5 latency from arrival to `detected_at` (Slack, 2026-12-12). Candles still bucket by the feed minute. An event stamped with an older minute than one already seen is a correction to a closed candle's close: it replaces that close and the indicators are rebuilt, but it is not a new price and evaluates no rules. `EVAL:` ticks keep their own timestamp. `detected_at` is the moment the tick was received plus the elapsed monotonic time, so a wall-clock step cannot show up as latency; detection latency proper (receipt to commit) is what the load test reports.

`./events loadtest` drives the real engine in-process (`--mode direct` like the feed worker, `--mode ws` through the WebSocket worker against a local simulated Twelve Data server, `--mode sync` like `/eval/ticks`) and prints ticks/s, alerts/s, heap and RSS every second and the receipt-to-commit latency at the end. Results on a 32-thread machine (GOGC=100):

| Scenario | Ticks/s | Alerts | Latency receipt to commit | Memory |
| --- | --- | --- | --- | --- |
| 100k rules, 10k symbols, 40% indicators, 5,000 rules firing on one tick every second, 200 rules replaced/s, 60 s | 50,000 sustained | 9,400/s | p50 23 ms, p99 302 ms, max 474 ms; storm max 155 ms | live heap ~140 MB |
| 100k rules, 10k symbols, 2,000-alert storm every second, 500 rules replaced/s, 3 min | 20,000 sustained | 3,900/s | p50 10 ms, p99 101 ms, max 184 ms | live heap flat at ~163 MB after 40 s, RSS ~383 MB |
| 50k rules through the WebSocket worker (`--mode ws`), 20 s | 20,000 | 4,300/s | p99 75 ms, max 87 ms | |
| 100k rules, flood (`--rate 0 --batch 64`) | 325,000 | 44,000/s | max 0.86 s | |
| `/eval/ticks`-style synchronous batches of 100 (`--mode sync`) | 16,500 | | request p50 4.7 ms, p99 14 ms | |

Before batching the same 100k-rule flood reached 1,500 ticks/s with 18 s latency: every message with an alert committed its own transaction and crossing rules rewrote their state on every tick.

## How duplicate alerts are prevented

Each (rule, symbol) slot keeps an edge state: whether the condition was true at the previous evaluation, and for each `crosses_*` comparison the previous relation of left to right. A rule fires only when the condition is true and was not true before. Every comparison is evaluated on every step, with no short-circuit, so crossing memory never goes stale.

An alert and the edge state that produced it are written in **one atomic commit** of the store (one SQLite transaction, or one journal record; see "Storage"), and `POST /eval/ticks` answers `200` only after that commit. By default the commit is fsynced before it is acknowledged; with `--journal-sync-every`, which the packaged service sets to 5 ms, it is acknowledged once written to the kernel and fsynced within the interval, which keeps the guarantee across `kill -9` but not across a power failure. After `kill -9` the state loaded from disk therefore either contains the alert and the "already fired" flag, or neither. The state that changes without an alert (condition went false again, crossing memory) is committed with the batch that changed it too, so a reset "already fired" flag cannot be lost and swallow the next firing. Feed candles are flushed at least every second; `/eval/ticks` candles are committed before the `200`. Alert ids are random and unique.

## Storage

Everything committed with alerts goes through one interface, `store.Store` (`app/store`): `Commit(batch)` makes the alerts, rule edge states, per-symbol timestamps, candles and daily/news progress of a batch durable together, or none of them. There are two implementations, chosen with `--store`; rules themselves stay in SQLite with both.

- `sqlite` (default): one transaction per batch on the SQLite database (WAL, `synchronous=FULL`, one writer connection, prepared statements).
- `journal` (`app/platform/journal`): an append-only log in segment files. A batch is one record, framed as length + CRC32C. One writer goroutine appends the records of all concurrent commits and fsyncs once before any of them is acknowledged (group commit); the shards encode their batches themselves, in parallel. At startup the whole log is replayed into memory: rule states, candles and an index of alerts by user; alerts are read back from the log for `GET /alerts`. A record cut short at the end of the last segment (a write torn by a crash) is truncated; a bad record anywhere else, or one followed by intact records, stops the start instead of dropping acknowledged data. A lock on the directory keeps a second process out, and any write error stops the journal (fail-stop: systemd restarts the service and replay restores the last acknowledged state).

Two journal options trade durability and tail latency for speed. Both are off by default in the binary; the packaged systemd unit sets `--journal-sync-every` from `EVENTS_SYNC_EVERY` (default `5ms`, `0` in `/etc/events/env` restores an fsync per commit):

- `--journal-sync-every <interval>` (the live instance runs `5ms`): a commit is acknowledged once it is written, and the writer fsyncs at this interval, on segment rollover and on shutdown. Written records are in the kernel, so `kill -9` still loses nothing and alerts stay exactly-once (kill harness, 10 kills per run). A power failure or kernel crash can lose the last interval of acknowledged commits; an alert and its state are lost together, so recovery never duplicates. Records that were never synced may reach the disk out of order, so in this mode recovery cuts the open segment at its first bad record instead of refusing to start. `0` fsyncs before every acknowledgement.
- `--journal-preallocate`: a new segment is written out as zeros first, so appends overwrite allocated blocks and the sync has no file metadata to commit: a durable append takes 75 µs instead of 212 µs on the server's disk. Writing a 64 MiB segment pauses commits for about 180 ms once per segment.

With `--journal-preallocate` and an fsync per commit the same test gives 4,981 requests/s at one client (p50 0.19 ms), 26,325 at 16 and 39,987 at 64. Added to a 5 ms interval it changes little (8,924 / 39,883 / 46,239) and brings the once-per-segment pause (max 177–235 ms), so the live instance runs without it. A 50 ms interval measured the same as 5 ms: the disk is no longer the limit.

Switching stores is one-way and refused while the other store holds data. Both pass the same conformance test (`app/store/conformance_test.go`), the public evals including level 3, and a kill harness with 64 KB segments (many segment rollovers) and 10 kills per run.

Measured on the live server (i7-7700, GOGC=100) against `/eval/ticks`, one tick per request unless noted:

| Concurrent clients | journal, `--journal-sync-every 5ms` (the live instance) | journal, fsync per commit | `--store sqlite` |
| --- | --- | --- | --- |
| 1 | 8,472 requests/s, p50 0.10 ms, p99 0.43 ms | 2,888 requests/s, p50 0.33 ms, p99 0.41 ms | 1,495 requests/s |
| 16 | 40,901 requests/s, p99 1.1 ms | 14,425 requests/s, p99 1.7 ms | 2,509 requests/s |
| 64 | 49,212 requests/s, p99 3.5 ms | 28,944 requests/s, p99 3.3 ms | 2,841 requests/s, p99 64 ms |
| 16, batches of 100 ticks | 331,000 ticks/s | 286,000 ticks/s | 7,600 ticks/s |

The journal pays at startup and in memory instead: replay takes about 0.6 s per 100 MB of journal (about 3 s for 495 MB; SQLite starts in 0.2 s), and the state lives in RAM (RSS 253 MB after that 495 MB replay).

A tick for an `EVAL:` symbol that is older than the previous one is rejected with `400` before anything is applied; the last timestamp per symbol is persisted.

## Credits

The key allows 610 credits per minute for the whole engine. The cost of a request is not hard-coded: the client reads it from the `Api-Credits-Request` header of every answer (on this key every endpoint measured, `/time_series`, indicators, `/earnings`, `/statistics`, `/press_releases`, costs 1, although the public docs list more for fundamentals).

- `/time_series` and the indicator endpoints take up to 120 symbols per request for the same 1 credit. The client batches them in one place (`twelvedata/batch.go`): requests to one endpoint whose parameters differ only in symbol and `outputsize` wait up to 50 ms for each other (or until 120 symbols), go out as one call with the largest `outputsize`, and each caller gets its own symbol's part, trimmed to what it asked for. An error for one symbol goes to that symbol only; a failed call (`429`, network) to all of them. The call is canceled only when every caller has given up. Fundamentals and `/press_releases` do not batch on the API side and are sent one per symbol.
- The stream uses the WebSocket, which spends no REST credits. Many rules on one symbol share one subscription.
- Stream indicators are computed locally from tick-built candles. Candles start on the UTC grid until a warm-up arrives; from then on they follow the grid of the API's own candles, which is off the UTC one for some symbols (a stock's 1h candles start at 09:30 ET), so the series continues the fetched history without overlap. Warm-up costs one `/time_series` fetch per (symbol, interval), shared by every rule that needs it, and only for real symbols (`EVAL:` symbols have no warm-up and persist their candles instead). Warm-ups wait in a queue served most-watched symbol first, with background priority; 120 workers fetch together, so warm-ups of one interval batch into 1 credit per 120 symbols and thousands of indicator rules created at once never block the tick path.
- A backtest fetches its symbols 120 at a time, so its prices cost 1 credit per 120 symbols, plus the same per distinct indicator; fundamentals cost one call per (endpoint, symbol). Responses are cached per UTC day (5 minutes for prices and indicators, 1 hour for fundamentals) and concurrent identical requests share one call, so a repeated backtest is free.
- All REST calls of the process pass through one `twelvedata.Budget`: at most 590 credits in any 60 s window (so every API minute stays under 610 whatever the clock offset), of which background work may use 550; 40 are kept for interactive work (backtests, rule creation), which batching makes cheap, and a background request also waits while an interactive one is queued. The budget follows the API's own count from `Api-Credits-Left`, so another process using the same key (a local run next to the deployed server) holds this one back instead of causing `429`s. On a `429` the budget holds every caller until the next minute plus a second, then the failed call is retried once; if that fails too the backtest answers `503` with `Retry-After`.
- News rules cost one `/press_releases` call per symbol per poll, shared by every rule and user on the symbol, at most 400 per minute: it is the main consumer of credits now that prices batch (see "News rules").
- Live daily rules cost one `/time_series` fetch per symbol per refresh, whatever the number of rules and users on it, and up to 120 refreshes run together, so a refresh round costs 1 credit per 120 symbols: about 42 credits for 5,000 symbols. sma, ema, rsi, macd, bbands and roc on `1day` are computed from that series (400 closes, within 0.001% of the API's values on the public fixtures); other indicators batch the same way, and fundamentals cost one call per (endpoint, symbol), only on a day with a new candle.

## Live daily rules

Daily rules (a `1day` or longer indicator, or a `field`) are run by `app/daily`. A candle dated D is closed from 00:00 UTC on D+1, the same rule the backtest uses. When a rule is created each of its symbols is refreshed with interactive priority (at startup, symbols with rules behind the latest candle are refreshed in the background): the crossing memory is seeded from the previous closed candle and the latest closed candle is evaluated as if the condition had been false, so a condition already true fires once, an always-false one never fires and `crosses_*` fires only for a crossing on that candle. `triggered_at` is the candle date at 00:00 UTC. Afterwards each symbol is polled again at 00:02 UTC; if the expected candle is not there yet (weekend for symbols without weekend candles is taken into account, holidays and API lag are not) it is polled again after 15 min, 30 min, 1 h, 2 h, then every 4 h until the next day. Every candle after the last evaluated one is evaluated in order, so a restart neither skips nor repeats a candle: the alert, the rule's edge state and the date of the last evaluated candle (`daily_state`) are committed in one transaction. One goroutine owns all daily state; refreshes run on up to 8 goroutines and hand their results back. A minute summary line (`daily refresh`) logs refreshes, alerts and credit use.

### Earnings

Earnings are fundamentals: `{"field": "earnings.earnings.0.surprise_prc"}` is the surprise of the latest reported quarter (the API lists reports newest first and has no entry for the upcoming one), and fields can be compared with each other, e.g. `earnings.earnings.0.eps_actual` `gt` `earnings.earnings.0.eps_estimate`. Fundamentals are fetched again with every new daily candle, so a report published on day D (before the open or after the close) is evaluated on candle D at the 00:02 UTC poll of D+1 and fires with `triggered_at` D. A rule is edge-triggered like any other: `surprise_prc > 5` fires when a report turns it true and not again while later reports keep it true. Fundamentals are not refreshed between candles: a report the API publishes during a market holiday is evaluated with the next candle.

## News rules

News are the symbol's press releases from Twelve Data `/press_releases` (the API has no `/news` endpoint: it answers `404`). Every item has an `id`, a publication `datetime` (UTC), a `title` and a `source`; there is no URL field. Stocks have them; crypto, forex and ETFs return an empty list.

A news rule uses the `news` operand, which is `1` when the item being evaluated matches and `0` otherwise: `{"left": {"news": {}}, "op": "gt", "right": {"value": 0}}` fires on every item, `{"news": {"contains": "dividend"}}` only on items whose title contains the text (ignoring case). The rule is evaluated once for every item published after the rule was created (items that already existed never fire) and fires once per item for which the condition holds, with `triggered_at` = the publication time and `values` = `news_id`, `title`, `published_at`, `source`. It can be combined with `value`, `field`, `price` and indicators of `1day` or longer, which are taken from the latest closed daily candle when the item is detected, e.g. "dividend news while the daily RSI is below 30"; those values are added to the alert. Intraday indicators (`400`: use `1day` or a separate stream rule) and `crosses_*` (`400`: a news rule has no series to cross) are rejected, and a news rule cannot be backtested. An item that did not match is consumed: it does not fire later when the RSI changes.

`app/news` has one owner goroutine for all news rules, like the daily worker. Each symbol with news rules is polled with one `/press_releases` call (the 10 newest items) shared by every rule on it; a second and third page are read only while the oldest item of the page is still fresh for some rule (after downtime or a burst of news). Each (rule, symbol) remembers the ids of the items it has evaluated (at most 64) in `news_state`, committed in the same transaction as the alerts, so after `kill -9` an item is either evaluated with its alerts or not at all and is never fired twice. Polls run at background priority and at most 400 per minute, so a symbol is polled every max(2 min, symbols / 400 per minute): up to 800 symbols every 2 minutes, 2,000 symbols every 5 minutes, leaving the rest of the background share to daily rules and warm-ups, which batch. The latest daily candle and fundamentals cost one `/time_series` call (plus fundamentals and non-local indicators) per symbol and poll, and only when a rule that compares them has a fresh item.

## Security notes

`user_id` in the URL is not authenticated: the task defines the API this way and its checks create arbitrary users without credentials. The path only namespaces data (every query filters by it). `POST /eval/ticks` is public too: the organizers dropped the bearer-token requirement, and it only accepts `EVAL:` symbols, so it cannot inject ticks for real market symbols. The API key is read from the environment, is never logged (it is redacted from connection errors) and `.env` is gitignored. Not hardened against resource abuse within the hackathon's scope: rules have size and nesting limits but no cap on distinct indicators per rule, there is no per-user cap on rules, and junk `EVAL:` symbols can fill the 10,000-symbol bound of `/eval/ticks`.

## Layout

See `CLAUDE.md` ("Layout") for the package map.
