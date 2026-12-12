# Alert engine

A Go service for the Twelve Data backend hackathon: users describe market events as rules, the engine watches the market and notifies each user exactly once per firing.

## Run

```bash
cp .env.example .env        # set TD_API_KEY and EVAL_TOKEN
go build -o events . && ./events serve --db events.db --addr :8080
```

Flags: `--addr` (HTTP, default `:8080`), `--db` (SQLite file), `--pprof` (default `localhost:6060`, empty disables), `--feed` (WebSocket URL; default Twelve Data with `TD_API_KEY`, `off` disables). The API description is served at `GET /openapi.json`.

Tests: `go test -race ./...`. Public evals: `python3 run_evals.py --url http://localhost:8080` (from the task repository's `evals/`).

## Levels

Status is filled in from real runs of the public evals and the tests in this repository.

| Level | Status |
| --- | --- |
| 1. Daily data (REST rules, `all`/`any`, backtest) | done: public daily evals 13/13 |
| 2. Stream (WebSocket prices, one alert per crossing) | done: public evals 9/9 on the live feed |
| 3. Restart (`kill -9`, rules kept, no repeats, stream back within 30 s) | done: public restart evals 3/3 |
| 4. Indicators on the stream | done: sma, ema, rsi, macd, bbands, roc from tick-built candles; within 0.015% of the API on 5min BTC/USD and EUR/USD (golden fixtures in `app/market/testdata`) |
| 5. Stream at scale | load-tested: 100k rules on 10k symbols at 50k ticks/s with 5,000-alert storms, alert latency max under 0.5 s, memory flat (see "Stream at scale") |
| 6. Fundamentals | backtest done (public F01-F03 3/3); live evaluation of daily rules comes with level 7 |
| 7. Credit budget under load | not started |
| 8. News and earnings | not started |
| 9. UI | done: `GET /` builds rules as a readable sentence (templates, nested all/any, JSON mode), lists active rules with a 30-day backtest, shows fired alerts live |

## Rules

A rule is `{name, symbols, condition}`; the condition is `all`, `any` or a comparison `left op right`, nested up to 16 levels. Operands are `value`, `price`, `indicator` and `field`; operators are `gt`, `gte`, `lt`, `lte`, `crosses_above`, `crosses_below`. The condition is evaluated independently for each symbol of the rule. See `/openapi.json` for the full schema.

A rule is a **stream** rule unless it uses a daily indicator (`1day` or longer) or a `field`; those are **daily** rules. Mixing intraday indicators with daily data in one rule is rejected with a `400` that says to create two rules. Every `400` is `{"error": "<json path>: <what to fix>"}`, for example `condition.all[1].left.indicator.interval: unsupported interval "13min" (supported: ...)`.

Adding an operand is one new type implementing `Operand` plus one entry in `operandParsers` (`app/rule/operand.go`); adding an operator is one entry in `opNames` and a case in `Compare.eval`.

## Indicators on the stream

The engine builds UTC-aligned candles per (symbol, interval) from ticks; a candle closes when the first tick of a later interval arrives, so for `EVAL:` symbols time is driven only by tick timestamps. On every tick the engine first closes a finished candle and pushes its close into the indicator calculators, then evaluates the rules with `price` = this tick, so an indicator value changes exactly when its candle closes. Calculators are shared per indicator spec and refcounted. Formulas follow the Twelve Data API (TA-Lib): Wilder RSI seeded with an SMA, EMA seeded with an SMA, MACD with TA-Lib seeding, population standard deviation for Bollinger bands. Adding an indicator is one type plus one registry entry in `app/market/calc.go`.

## How rules are found for a tick

Rules are indexed by symbol. The engine has one shard goroutine per CPU; a symbol is hashed to a shard, and that shard exclusively owns the state of its symbols: the last price and a list of rule *slots* (one slot per rule and symbol, holding the rule's edge state). A tick is sent to the shard of its symbol and evaluated against only that symbol's slots, with no locks on the tick path. Rule creation and deletion travel on the same channel as ticks, so a rule sees exactly the ticks that arrive after it was added. WebSocket ticks and `POST /eval/ticks` ticks enter through the same `Engine.Ingest`.

The WebSocket worker subscribes to the symbols of active stream rules (reference-counted, so many rules on one symbol cost one subscription), re-subscribes after reconnect and sends heartbeats. `EVAL:` symbols never reach the WebSocket. When the last rule on a symbol is deleted, the symbol is unsubscribed and its shard state (price, candles, indicators) is released; a symbol without rules keeps no state at all.

Symbols the server refuses in `subscribe-status` (`fails`, e.g. "You are not authorized to access XLON data" for exchanges outside the plan) are logged with a running count and retried with backoff (1 minute doubling to 30). A probe with 304 symbols on our key subscribed 142 and refused 162, all for exchange entitlements; no symbol-count limit was hit.

## Stream at scale

A shard handles every message already queued before it commits, and one committer goroutine merges the pending writes of all shards into one transaction, so one fsync covers the alerts of many ticks and shards; the busier the stream, the larger the batches. A rule's state is written only when it changes. For WebSocket ticks `triggered_at` is the receive time (millisecond precision), because the feed `timestamp` is minute-aligned; candles still bucket by the feed timestamp. `detected_at` is `triggered_at` plus the elapsed monotonic time, so a wall-clock step cannot show up as latency.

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

An alert and the edge state that produced it are written in **one SQLite transaction** (WAL, `synchronous=FULL`, one writer connection), and `POST /eval/ticks` answers `200` only after that commit. After `kill -9` the state loaded from disk therefore either contains the alert and the "already fired" flag, or neither. The state that changes without an alert (condition went false again, crossing memory) is flushed every second and with every alert commit; a stale copy can only make the engine more conservative, never fire a second time. Alert ids are random and unique in the table.

A tick for an `EVAL:` symbol that is older than the previous one is rejected with `400` before anything is applied; the last timestamp per symbol is persisted.

## Credits

Every Twelve Data call costs 1 credit and the key allows 610 per minute for the whole engine.

- The stream uses the WebSocket, which spends no REST credits. Many rules on one symbol share one subscription.
- Stream indicators are computed locally from tick-built candles. Warm-up costs one `/time_series` call per (symbol, interval), shared by every rule that needs it, and only for real symbols (`EVAL:` symbols have no warm-up and persist their candles instead). Warm-ups wait in a queue served most-watched symbol first through the source's limiter (300/min by default), so thousands of indicator rules created at once never exceed the budget or block the tick path.
- A backtest costs one `/time_series` call per symbol plus one call per distinct indicator and one per distinct fundamentals endpoint; operands that repeat are fetched once. Responses are cached per UTC day (5 minutes for prices and indicators, 1 hour for fundamentals) and concurrent identical requests share one call, so a repeated backtest is free.
- All REST calls pass through one limiter (`twelvedata.Limiter`, a token bucket at 400/min by default). A `429` is reported as a distinct error and the backtest answers `503` with `Retry-After` instead of retrying in a loop.

## Security notes

`user_id` in the URL is not authenticated: the task defines the API this way and its checks create arbitrary users without credentials. The path only namespaces data (every query filters by it). `POST /eval/ticks` requires `Authorization: Bearer $EVAL_TOKEN`. The API key is read from the environment, is never logged (it is redacted from connection errors) and `.env` is gitignored.

## Layout

See `CLAUDE.md` ("Layout") for the package map.
