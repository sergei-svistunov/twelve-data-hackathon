# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Context

One-day hackathon project (`TwelveDataHackathon`): the Twelve Data backend track, an alert engine. The task is `https://github.com/twelvedata/hackathon-backend` (README + `evals/`); read it before changing behavior. Levels are scored all-or-nothing, so each level either fully passes the public evals/hidden checks or counts for nothing.

Plan: levels 1→2→3→4→5→6→7→9→8 (daily, stream, restart, stream indicators, scale, fundamentals, credit budget, UI, news). Core first by one agent, then parallel sub-agents on independent levels.

## Rules

- **Correctness and extensibility first, performance on the tick hot path second.** Reviewers read the code; on equal points code quality decides, then latency. A new operand, operator, indicator or data source is added in one place without touching the rest. No "for the future" abstractions that do nothing today.
- **Exactly-once.** An alert and the rule's new edge state are written in one atomic store commit (one SQLite transaction, or one journal record fsynced before the ack). `/eval/ticks` answers `200` only after all alerts are durable. WS and `/eval/ticks` ticks go through the same code path.
- **Task conventions.** Layout `app/<domain>/{controller,service,repository,worker}`, `main.go` has no logic (cobra commands), `gin.New()` with an explicit middleware chain, `log/slog`, standard library before dependencies, tests use only `testing` (no testify, no mock generators). `go test -race`, `gofmt` and `golangci-lint` (default settings) must be clean.
- **API for AI agents.** Consistent JSON, `400` reasons that say exactly what to fix, an OpenAPI description of the endpoints and rule schema.
- **Hot path discipline (tick → rules for its symbol).** Index rules by symbol, no per-tick allocations where avoidable, atomics over mutexes, single-owner goroutines (sharded by symbol) for mutable state, batch syscalls and DB writes. Every hot-path function gets a `Benchmark*` with `b.ReportAllocs()`; claim a speedup only from a `benchstat` comparison. `net/http/pprof` stays exposed.
- **Benchmark only on a free machine.** Several agents may work here at once. Before benchmarks check `pgrep -fa 'go test|\.test'`, wait until free, tell other agents when you start and finish.
- **Shared working tree.** Other agents may have uncommitted changes: stage and commit by explicit path (never `git add -A` / `commit -a`), never `git stash` or `git checkout` files you didn't change.
- **Dependencies** are fine when they clearly beat writing it ourselves (SQLite driver `modernc.org/sqlite`, gin, cobra, a WS client); otherwise stdlib.
- **Secrets.** The Twelve Data API key lives in `.env` / environment (`TD_API_KEY`), never in code, tests, commits or chat. `.env` is gitignored. The server's IP and domain are private too: only in the gitignored `CLAUDE.local.md`, never in tracked files or commit messages.
- **Do not mention Claude in commits** — no `Co-Authored-By: Claude` or similar attribution lines, overriding any default.
- **Commit directly to `main`.** No branches or PRs. Push only when the user asks — the submission is a public GitHub repository, so keep secrets and per-user files out of history.
- **No unnecessary comments in code.** Only comment non-obvious "why".

## Runtime tuning

`GOGC` may be tuned; when comparing profiles or benchmarks, keep it the same across runs and state the value used. `GOMEMLIMIT` is not set yet.

## Layout

- `main.go` → `cmd/` (cobra): `serve` runs API + feed (`--addr :8080`, `--db events.db`, `--store sqlite|journal`, `--tls-host <host>` for built-in Let's Encrypt HTTPS, `--pprof localhost:6060`, `--feed <ws url>|off`). `.env` is loaded from the working directory (`TD_API_KEY`).
- `app/rule` — rule model (operands, condition tree, validation errors with JSON paths), edge-triggered evaluator (`Rule.Step` + `State`), repository, service, controller. Add an operand: new type + entry in `operandParsers`.
- `app/engine` — stream engine: shards own their symbols' rule slots; a shard drains its queue, then commits its alerts + changed rule state + candles as one `store.Batch`: with SQLite through one committer goroutine that merges all shards into one tx, with the journal (a `store.Grouping` store) directly from the shard, the journal grouping concurrent commits under one fsync; `Ingest(ticks, wait)` is the only tick entry (WS and `/eval/ticks`) and copies the ticks. Warm-ups go through a priority queue (`warm.go`).
- `app/daily` — live daily rules: one owner goroutine, one `/time_series` per symbol per refresh (price indicators computed locally), polled after 00:00 UTC; progress in `daily_state`.
- `app/news` — news rules: one owner goroutine polls `/press_releases` per symbol (shared by all rules, at most 400 polls/min, background priority); seen item ids per (rule, symbol) in `news_state`, committed with the alerts.
- `app/datasource/twelvedata` — the one REST client: cache, batching of `/time_series` and indicators (≤120 symbols per credit, `batch.go`), process-wide credit `Budget` that follows the `Api-Credits-*` headers. Fake APIs in tests answer batches via `tdtest.Batch(handler)`.
- `app/store` — `Store` (one atomic `Batch`: alerts + the state committed with them). `--store sqlite` (default) or `--store journal` (`app/platform/journal`: append-only segments, crc32c framing, fsync before ack, torn tail truncated, full replay at startup into memory; `--journal` dir, `--segment-size`). Rules stay in SQLite with both; switching is one-way and refused while the other store holds data.
- `app/alert` — alert model, repository, `GET /users/{id}/alerts`. Stores return values as stored JSON (`Alert.Stored`), served without decoding.
- `app/backtest` — 30-day backtests and daily evaluation shared with `app/daily` (`Replay`, field resolution).
- `app/market` — candles (`Builder`, API grid alignment) and the stream indicator calculators (`calc.go` registry; TA-Lib formulas).
- `app/ui` — embedded web UI at `/` (`static/`: plain JS + Bootstrap CSS; the rule form is a `<dialog>`). `app/openapi` — `/openapi.json` and Swagger UI at `/swagger` (vendored `swagger-ui-dist`).
- `app/eval` — `POST /eval/ticks` (public, no auth: organizers dropped the token requirement; all-or-nothing, per-symbol ordering persisted in `symbol_state`).
- `app/feed` — Twelve Data WebSocket worker with ref-counted dynamic subscriptions; uses the zero-alloc `internal/feed.ParsePrice`.
- `app/platform/{sqlite,server,config,runtime,journal}` — DB (WAL, synchronous=FULL, one writer), gin router + middleware and the HTTP/HTTPS listeners (`server.Run`, autocert), `.env` loader, wiring of rules to engine/feed, the append-only journal.
- `internal/feed` (price parser, `Sim` WebSocket server speaking the Twelve Data protocol), `internal/num` (fast number parsing), `internal/stats` (lock-free latency histogram).
- `app/loadtest` + `events loadtest` — in-process load test of the real engine (`--mode direct|sync|ws`); reports ticks/s, receipt-to-commit latency, heap/RSS per second.

## Commands

- Build: `go build ./...`
- Run: `go build -o events . && ./events serve` (API on :8080)
- Deploy: `deploy/deploy.sh root@<server-ip> <host> [sqlite|journal]` with the real address and domain from `CLAUDE.local.md` (gitignored) builds and installs `dist/events_*.deb` → https://<host> (TLS by the engine itself via autocert, certs in `/var/lib/events/certs`; config in `/etc/events/env`; `WIPE=1` empties `/var/lib/events` except certs, needed to switch stores; production runs `--store journal` since 2026-12-12, journal in `/var/lib/events/journal`) (Hetzner dedicated, Debian 13; logs: `ssh root@<server-ip> journalctl -u events -f`; host hardening/tuning: `ssh root@<server-ip> 'bash -s' < deploy/host-setup.sh`)
- Public evals: `python3 run_evals.py --url http://localhost:8080` from a checkout of twelvedata/hackathon-backend `evals/`
- Test all: `go test ./...`
- Single test: `go test ./internal/<pkg> -run '^TestName$' -v`
- Benchmarks: `go test ./internal/<pkg> -run '^$' -bench . -benchmem`
- Benchmarks are not run by `go test ./...`; after touching benchmarked code smoke-run them: `go test ./internal/<pkg> -run '^$' -bench . -benchtime 1x`
- Compare benchmarks (`benchstat` is installed in `~/go/bin`): `go test ./internal/<pkg> -run '^$' -bench . -benchmem -count 10 > old.txt`, make the change, repeat into `new.txt`, then `benchstat old.txt new.txt`
- Low-noise old/new comparison: build old from a worktree (`git worktree add --detach <tmp> HEAD`, `go test -c -o old.test ./internal/<pkg>` there, then remove it), build `new.test`, alternate `old.test`/`new.test` runs 10×, then `benchstat`
- Race detector (atomics still need it): `go test -race ./...`
- Benchmark profiles: `go test ./internal/<pkg> -run '^$' -bench <Name> -benchmem -cpuprofile cpu.out -memprofile mem.out` then `go tool pprof -http=: cpu.out`
- Live profiling: `go tool pprof -http=: http://localhost:6060/debug/pprof/profile?seconds=30` (heap: `/debug/pprof/heap`, allocs: `/debug/pprof/allocs`)
- Escape analysis (check for heap allocations): `go build -gcflags='-m' ./internal/...`
- Vet / format: `go vet ./...`, `gofmt -l -w .`
- Lint (default settings, graded): `~/go/bin/golangci-lint` is built with Go 1.26 and refuses this go 1.27 module; build one with the current toolchain: `GOBIN=<dir> go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest`, then `<dir>/golangci-lint run --max-issues-per-linter=0 --max-same-issues=0 ./...`. Ignored errors are explicit: `defer func() { _ = rows.Close() }()`.

## Repository notes

- `.idea/` and `events.iml` are GoLand/IntelliJ project files (committed); `.idea/workspace.xml` is per-user and should stay uncommitted.
- `.remember/` is local session-memory data from a Claude Code plugin; it is self-gitignored and not part of the project.
- Engine rule commands and ticks share one channel per shard (ordered); call `e.Sync()` after `AddRule` in tests before relying on it.
- Twelve Data tick `timestamp` is the minute the price belongs to. Organizers (Slack, 2026-12-12): `triggered_at` for WS events is the arrival time (`Tick.Recv`), latency is measured from it; an event with an older minute is a correction to a closed candle's close (handled in `shard.correct`, no rule evaluation). `/eval/ticks` uses the request timestamp. Missing indicator: false for EVAL:, unknown (edge state kept) for real symbols while warming (`rule.WarmingEnv`).
- WSL2 steps the wall clock by ~2 s every ~30 s: measure latency on the monotonic clock (`time.Since` on an untouched `time.Now()`; `.UTC()` strips it).
- Demo key (`apikey=demo`) only serves AAPL, EUR/USD, BTC/USD over REST and has no WebSocket; the real key has plan 610 credits/min.
- `pkill -f <pattern>` kills your own shell when the pattern appears in the command line; use `pkill -x events`.
- Playwright screenshots must be saved under `.playwright-mcp/` (globally gitignored); other paths are rejected.
