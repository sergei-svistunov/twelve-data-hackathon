# Load cases

Case files in the format of the task's `evals/public_cases.json`, sized after levels 5 and 7: "hundreds of users, thousands of rules, the whole market" on the stream and "thousands of instruments under load" in daily rules. The task's unchanged `run_evals.py` runs them with `--cases`; hundreds of users are that script started in parallel with different `--user` values.

| File | Section | What it checks |
| --- | --- | --- |
| `load_stream.json` | `stream` | Per ticking crypto/forex symbol: always true (1 alert), never true (0), nested `all`/`any` true (1) and false (0), `rsi` 1min `>= 0` (1, needs the `/time_series` warm-up), `bbands` 5min upper `>=` lower (1); plus rules on 25 symbols each (1 alert per symbol). |
| `load_daily_live.json` | `stream` | Live daily rules (`price > 0` and `sma(1day, 5) > 0`) on about a thousand stocks, ETFs, crypto and forex pairs, 50 symbols per rule: exactly one alert per symbol. With many users the symbols repeat, so the credits spent should stay flat. |
| `load_backtest.json` | `daily` | 30-day backtests on about 150 symbols: price crossing a level inside its range, price crossing `sma(10)`, `all` and `any` with re-arming. Expected dates come from an independent reference in `gen_load_cases.py`, which reproduces the public daily cases D01, D02, D04, D07, D09, D10 and D12. |

Expected counts never come from the engine. Stream symbols are the ones that ticked during a one-minute probe when the files were generated, so a symbol that goes quiet later can show up as a miss. Backtest expectations hold until the windows move (00:00 UTC for crypto and forex, the next trading day for stocks); a case whose condition already held on the day before the window is left out, because the task does not say whether it fires on the first day.

## Results on this engine (2026-12-12, one user, live key)

| File | Result | Notes |
| --- | --- | --- |
| `load_stream.json` (177 symbols, 1,074 checks) | 1,051 / 1,074 | All 23 misses are 5 symbols (SFP, SHIB, TONE, UMA, WAXP/USD) that ticked during the probe but sent no event in the next 5 minutes; every check on the other 172 symbols passed, warm-ups included. Receipt-to-commit latency: p50 0.5 ms, p99 1 ms, max 4 ms. |
| `load_daily_live.json` (933 instruments, 19 rules of 50 symbols) | 23 / 23 | Every instrument fired exactly once. |
| `load_backtest.json` (551 backtests on 150 symbols) | 551 / 551 | |

## Run

From a checkout of `twelvedata/hackathon-backend/evals`:

```sh
# one user
python3 run_evals.py --url http://localhost:8080 --cases <repo>/evals/load/load_stream.json --only stream --stream-wait 300
python3 run_evals.py --url http://localhost:8080 --cases <repo>/evals/load/load_daily_live.json --only stream --stream-wait 400
python3 run_evals.py --url http://localhost:8080 --cases <repo>/evals/load/load_backtest.json --only daily

# hundreds of users at once
mkdir -p out
for i in $(seq 1 100); do
  python3 run_evals.py --url http://localhost:8080 --cases <repo>/evals/load/load_stream.json \
    --only stream --stream-wait 300 --user load-$i > out/$i.txt 2>&1 &
done; wait
grep -h FAIL out/*.txt | sort | uniq -c
```

With `--only` the script prints section results; its level lines need all sections and stay `fail`.

## Regenerate

```sh
TD_API_KEY=... python3 gen_load_cases.py --url http://localhost:8080 --out .
```

`--url` is a running engine used only to find symbols that tick on the WebSocket. The script spends about 1,300 REST credits, paced by `--credits` per minute. Sizes: `--stream-symbols`, `--daily-symbols`, `--backtest-symbols`.

The Twelve Data plan refuses WebSocket subscriptions past about 500 symbols per key ("no credits are left to subscribe to any new symbols"), so the stream part probes at most `--ws-limit` (450) symbols; "the whole market" on the stream is bounded by the plan, not the engine.
