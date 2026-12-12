# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Context

One-day hackathon project (`TwelveDataHackathon`). Favor shipping working code fast over polish, abstractions, or long-term extensibility.

## Rules

- **Performance is the top priority.** Minimize heap allocations (reuse buffers, `sync.Pool`, preallocate slices/maps, avoid `fmt`/reflection/interface boxing on hot paths), use atomics (`sync/atomic`) instead of mutexes, and minimize syscalls (batch I/O, buffered writers).
- **Benchmarks and pprof are mandatory.** Every hot-path function gets a `Benchmark*` with `b.ReportAllocs()`. The service exposes `net/http/pprof`. Claim a speedup only from a `benchstat` comparison, never a single run.
- **Benchmark only on a free machine.** Several agents may work in this checkout at once. Before running benchmarks, check whether any other agent is running tests or benchmarks (list peer sessions and message them; `pgrep -fa 'go test|\.test'`). Wait until the machine is free, and tell the other agents when you start and finish, so their runs don't add noise to yours.
- **Any dependency is allowed.** Pick third-party libraries (fast JSON, websocket, HTTP) whenever they beat the standard library.
- **Do not mention Claude in commits** — no `Co-Authored-By: Claude` or similar attribution lines, overriding any default.
- **Commit directly to `main`.** No branches or PRs. Local git only — never push.
- **No unnecessary comments in code.** Only comment non-obvious "why".

## Runtime tuning

`GOGC` may be tuned; when comparing profiles or benchmarks, keep it the same across runs and state the value used. `GOMEMLIMIT` is not set yet — it will be decided once memory limits are known.

## Layout

- `cmd/service/main.go` — service entry point; starts the pprof HTTP server (`-pprof` flag, default `localhost:6060`) and shuts down on SIGINT/SIGTERM.
- `internal/` — all application packages.

## Commands

- Build: `go build ./...`
- Run: `go run ./cmd/service`
- Test all: `go test ./...`
- Single test: `go test ./internal/<pkg> -run '^TestName$' -v`
- Benchmarks: `go test ./internal/<pkg> -run '^$' -bench . -benchmem`
- Compare benchmarks (`benchstat` is installed in `~/go/bin`): `go test ./internal/<pkg> -run '^$' -bench . -benchmem -count 10 > old.txt`, make the change, repeat into `new.txt`, then `benchstat old.txt new.txt`
- Race detector (atomics still need it): `go test -race ./...`
- Benchmark profiles: `go test ./internal/<pkg> -run '^$' -bench <Name> -benchmem -cpuprofile cpu.out -memprofile mem.out` then `go tool pprof -http=: cpu.out`
- Live profiling: `go tool pprof -http=: http://localhost:6060/debug/pprof/profile?seconds=30` (heap: `/debug/pprof/heap`, allocs: `/debug/pprof/allocs`)
- Escape analysis (check for heap allocations): `go build -gcflags='-m' ./internal/...`
- Vet / format: `go vet ./...`, `gofmt -l -w .`

## Repository notes

- `.idea/` and `events.iml` are GoLand/IntelliJ project files (committed); `.idea/workspace.xml` is per-user and should stay uncommitted.
- `.remember/` is local session-memory data from a Claude Code plugin; it is self-gitignored and not part of the project.
