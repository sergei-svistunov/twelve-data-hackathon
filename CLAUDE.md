# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Context

One-day hackathon project (`TwelveDataHackathon`). Favor shipping working code fast over polish, abstractions, or long-term extensibility.

## Rules

- **Performance is the top priority.** Minimize heap allocations (`sync.Pool`, avoid `fmt`/reflection/interface boxing on hot paths), and use atomics (`sync/atomic`) instead of mutexes.
- **Batch work to minimize syscalls.** Use large `bufio` readers/writers, coalesce many frames/messages into one `Write`, and flush when the input buffer drains (`rd.Buffered() == 0`) rather than per item; hand work between goroutines in batches, not one item per channel send.
- **Preallocate buffers and reuse them across calls.** Size slices/maps up front (`make(T, 0, n)`), keep scratch buffers in the owning struct and reset with `buf = buf[:0]`, and write APIs as `AppendX(dst []byte, …) []byte` / `Next(dst []T) []T` so callers supply the memory.
- **Prefer single-owner goroutines over shared state.** Give each piece of mutable state one owning goroutine (sharded by key) that mutates it without locks; others send it work via channels or batches instead of sharing it.
- **Avoid unnecessary memory copying.** Sub-slice input buffers instead of copying them, pass large structs by pointer, and avoid `string`↔`[]byte` conversions and `append` growth on hot paths. Use `unsafe` (e.g. `unsafe.String`/`unsafe.Slice`) where it avoids a copy, with a comment on why the aliasing is safe.
- **Minimize heap objects to offload the GC.** Prefer flat arrays/slices of values and index-based links over pointer-linked objects and per-item allocations; pointer-free memory is never scanned.
- **Benchmarks and pprof are mandatory.** Every hot-path function gets a `Benchmark*` with `b.ReportAllocs()`. The service exposes `net/http/pprof`. Claim a speedup only from a `benchstat` comparison, never a single run.
- **Benchmark only on a free machine.** Several agents may work in this checkout at once. Before running benchmarks, check whether any other agent is running tests or benchmarks (list peer sessions and message them; `pgrep -fa 'go test|\.test'`). Wait until the machine is free, and tell the other agents when you start and finish, so their runs don't add noise to yours.
- **Shared working tree.** Other agents may have uncommitted changes here: stage and commit by explicit path (never `git add -A` / `commit -a`), and never `git stash` or `git checkout` files you didn't change.
- **Any dependency is allowed.** Pick third-party libraries (fast JSON, websocket, HTTP) whenever they beat the standard library.
- **Do not mention Claude in commits** — no `Co-Authored-By: Claude` or similar attribution lines, overriding any default.
- **Commit directly to `main`.** No branches or PRs. Push only when the user asks — the submission is a public GitHub repository (deadline 19:30 Dubai), so keep secrets and per-user files out of history.
- **No unnecessary comments in code.** Only comment non-obvious "why".

## Runtime tuning

`GOGC` may be tuned; when comparing profiles or benchmarks, keep it the same across runs and state the value used. `GOMEMLIMIT` is not set yet — it will be decided once memory limits are known.

## Layout

- `cmd/service/main.go` — wiring + flags: `-addr` (UI/API, `:8080`), `-pprof` (`localhost:6060`), `-feed` URL (repeatable), `-sub` subscribe msg (repeatable), `-sim N` in-process simulated feed.
- `internal/engine` — sharded rule engine; each shard goroutine owns its symbols' state (no locks on tick path).
- `internal/alerts` — per-user alert log with sequence numbers; clients resume with `since=seq` (exactly-once).
- `internal/feed` — zero-alloc WS frame reader + price parser, `Sim` flood generator.
- `internal/api` — REST + `/ws` alert stream + `/api/stats`; UI is embedded `internal/api/static/index.html`.
- `internal/symbols` — symbol→ID registry, map `Cache` and array `Trie`; `testdata/td_symbols.txt.gz` is the real Twelve Data symbol list (196k).
- `internal/stats` — lock-free latency histogram.

## Commands

- Build: `go build ./...`
- Run: `go run ./cmd/service`
- Run with simulated flood: `go run ./cmd/service -sim 2000 -sim-rate 200000`, UI at http://localhost:8080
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

## Repository notes

- `.idea/` and `events.iml` are GoLand/IntelliJ project files (committed); `.idea/workspace.xml` is per-user and should stay uncommitted.
- `.remember/` is local session-memory data from a Claude Code plugin; it is self-gitignored and not part of the project.
- Engine rule commands and ticks travel on separate channels; tests must call `e.Sync()` after `AddRule` before pushing ticks.
- `symbols.NewSymbols()` for market symbols (merges bytes outside the trie alphabet), `symbols.New()` for exact names (users); `NewTrie` panics on an exact registry.
- `pkill -f <pattern>` kills your own shell when the pattern appears in the command line; match the binary path exactly.
- Playwright screenshots must be saved under `.playwright-mcp/` (globally gitignored); other paths are rejected.
