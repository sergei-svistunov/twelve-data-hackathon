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
| 1. Daily data (REST rules, `all`/`any`, backtest) | in progress |
| 2. Stream (WebSocket prices, one alert per crossing) | done: public evals 9/9 on the live feed |
| 3. Restart (`kill -9`, rules kept, no repeats, stream back within 30 s) | done: public restart evals 3/3 |
| 4. Indicators on the stream | in progress |
| 5. Stream at scale | design supports it, not yet load-tested |
| 6. Fundamentals | in progress |
| 7. Credit budget under load | not started |
| 8. News and earnings | not started |
| 9. UI | done: `GET /` builds rules as a readable sentence (templates, nested all/any, JSON mode), lists active rules with a 30-day backtest, shows fired alerts live |

## Rules

A rule is `{name, symbols, condition}`; the condition is `all`, `any` or a comparison `left op right`, nested up to 16 levels. Operands are `value`, `price`, `indicator` and `field`; operators are `gt`, `gte`, `lt`, `lte`, `crosses_above`, `crosses_below`. The condition is evaluated independently for each symbol of the rule. See `/openapi.json` for the full schema.

A rule is a **stream** rule unless it uses a daily indicator (`1day` or longer) or a `field`; those are **daily** rules. Mixing intraday indicators with daily data in one rule is rejected with a `400` that says to create two rules. Every `400` is `{"error": "<json path>: <what to fix>"}`, for example `condition.all[1].left.indicator.interval: unsupported interval "13min" (supported: ...)`.

Adding an operand is one new type implementing `Operand` plus one entry in `operandParsers` (`app/rule/operand.go`); adding an operator is one entry in `opNames` and a case in `Compare.eval`.

## How rules are found for a tick

Rules are indexed by symbol. The engine has one shard goroutine per CPU; a symbol is hashed to a shard, and that shard exclusively owns the state of its symbols: the last price and a list of rule *slots* (one slot per rule and symbol, holding the rule's edge state). A tick is sent to the shard of its symbol and evaluated against only that symbol's slots, with no locks on the tick path. Rule creation and deletion travel on the same channel as ticks, so a rule sees exactly the ticks that arrive after it was added. WebSocket ticks and `POST /eval/ticks` ticks enter through the same `Engine.Ingest`.

The WebSocket worker subscribes to the symbols of active stream rules (reference-counted, so many rules on one symbol cost one subscription), re-subscribes after reconnect and sends heartbeats. `EVAL:` symbols never reach the WebSocket.

## How duplicate alerts are prevented

Each (rule, symbol) slot keeps an edge state: whether the condition was true at the previous evaluation, and for each `crosses_*` comparison the previous relation of left to right. A rule fires only when the condition is true and was not true before. Every comparison is evaluated on every step, with no short-circuit, so crossing memory never goes stale.

An alert and the edge state that produced it are written in **one SQLite transaction** (WAL, `synchronous=FULL`, one writer connection), and `POST /eval/ticks` answers `200` only after that commit. After `kill -9` the state loaded from disk therefore either contains the alert and the "already fired" flag, or neither. The state that changes without an alert (condition went false again, crossing memory) is flushed every second and with every alert commit; a stale copy can only make the engine more conservative, never fire a second time. Alert ids are random and unique in the table.

A tick for an `EVAL:` symbol that is older than the previous one is rejected with `400` before anything is applied; the last timestamp per symbol is persisted.

## Credits

Every Twelve Data call costs 1 credit and the key allows 610 per minute for the whole engine. The stream uses the WebSocket, which does not spend REST credits. Daily data and backtests use REST; see the section below once level 1 and 7 land.

## Security notes

`user_id` in the URL is not authenticated: the task defines the API this way and its checks create arbitrary users without credentials. The path only namespaces data (every query filters by it). `POST /eval/ticks` requires `Authorization: Bearer $EVAL_TOKEN`. The API key is read from the environment, is never logged (it is redacted from connection errors) and `.env` is gitignored.

## Layout

See `CLAUDE.md` ("Layout") for the package map.
