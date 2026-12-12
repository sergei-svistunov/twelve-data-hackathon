#!/usr/bin/env python3
"""Generate load cases for run_evals.py (twelvedata/hackathon-backend evals/).

The task's level 5 asks for "hundreds of users, thousands of rules, the whole
market" on the stream and level 7 for "thousands of instruments" in daily rules
within the credit limit. This script writes case files in the public_cases.json
format, so the unchanged run_evals.py can drive them with --cases:

  load_stream.json       stream rules with deterministic alert counts (always,
                         never, nested all/any, multi-symbol, warmed-up indicators)
                         on symbols that actually tick right now
  load_daily_live.json   live daily rules on many instruments; each fires exactly
                         once per symbol, so the run shows whether polling them
                         stays within the credits
  load_backtest.json     backtests on many symbols; expected alerts come from an
                         independent reference over /time_series in this script

Usage (TD_API_KEY in the environment; standard library only):

  python3 gen_load_cases.py --url http://localhost:8080 --out .

--url is an engine used only to find which symbols tick on the WebSocket now
(it subscribes them under a throw-away user for --probe seconds, then deletes
the rule). Expected counts never come from the engine.
"""
import argparse
import json
import os
import random
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

API = "https://api.twelvedata.com/"


class TD:
    """Twelve Data REST client paced under the per-minute credit limit."""

    def __init__(self, key, per_minute):
        self.key, self.gap, self.last = key, 60.0 / per_minute, 0.0

    def get(self, path, **params):
        wait = self.last + self.gap - time.time()
        if wait > 0:
            time.sleep(wait)
        self.last = time.time()
        url = API + path + ("?" + urllib.parse.urlencode(params) if params else "")
        req = urllib.request.Request(url, headers={"Authorization": "apikey " + self.key})
        for attempt in range(3):
            try:
                with urllib.request.urlopen(req, timeout=60) as r:
                    doc = json.load(r)
            except urllib.error.HTTPError as e:
                doc = {"status": "error", "code": e.code}
            if doc.get("code") == 429:
                time.sleep(61 - datetime.now(timezone.utc).second)
                continue
            return doc
        return {"status": "error", "code": 429}


def engine(url, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url + path, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read()
            return r.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]


def probe_ticking(url, symbols, seconds):
    """Symbols that sent at least one WebSocket tick within `seconds`."""
    user = "load-probe-" + secrets.token_hex(4)
    ids = []
    for i in range(0, len(symbols), 1000):
        st, body = engine(url, "POST", f"/users/{user}/rules", {
            "name": "probe", "symbols": symbols[i:i + 1000],
            "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 0}}})
        if st != 201:
            sys.exit(f"probe rule rejected: {st} {body}")
        ids.append(body["rule_id"])
    print(f"probing {len(symbols)} symbols for {seconds} s ...", file=sys.stderr)
    time.sleep(seconds)
    _, body = engine(url, "GET", f"/users/{user}/alerts")
    for rid in ids:
        engine(url, "DELETE", f"/users/{user}/rules/{rid}")
    seen = {a["symbol"] for a in body["alerts"]}
    return [s for s in symbols if s in seen]


def daily_closes(td, symbol, n):
    """Closed daily candles (date, close), oldest first; today's candle is still open."""
    doc = td.get("time_series", symbol=symbol, interval="1day", outputsize=n + 2, timezone="UTC")
    if doc.get("status") == "error" or not doc.get("values"):
        return None
    today = datetime.now(timezone.utc).date().isoformat()
    rows = [(v["datetime"][:10], float(v["close"])) for v in doc["values"] if v["datetime"][:10] < today]
    rows.sort()
    return rows[-n:] if len(rows) >= n else None


# --- reference evaluator (task semantics, written independently of the engine) ---

def sma(closes, i, n):
    return sum(closes[i - n + 1:i + 1]) / n if i >= n - 1 else None


def operand(o, closes, i):
    if "value" in o:
        return o["value"]
    if "price" in o:
        return closes[i]
    ind = o["indicator"]
    assert ind["name"] == "sma" and ind["interval"] == "1day"
    return sma(closes, i, ind["time_period"])


class Tie(Exception):
    """Both sides are equal up to the API's rounding: which side wins is not observable."""


def holds(cond, closes, i):
    """Condition on candle i; None when an operand is not available yet."""
    if "all" in cond or "any" in cond:
        parts = [holds(c, closes, i) for c in cond.get("all", cond.get("any"))]
        if None in parts:
            return None
        return all(parts) if "all" in cond else any(parts)
    l, r = operand(cond["left"], closes, i), operand(cond["right"], closes, i)
    if l is None or r is None:
        return None
    if abs(l - r) <= 1e-6 * max(abs(l), abs(r)):
        raise Tie()
    op = cond["op"]
    if op in ("crosses_above", "crosses_below"):
        if i == 0:
            return None
        pl, pr = operand(cond["left"], closes, i - 1), operand(cond["right"], closes, i - 1)
        if pl is None or pr is None:
            return None
        return pl <= pr and l > r if op == "crosses_above" else pl >= pr and l < r
    return {"gt": l > r, "gte": l >= r, "lt": l < r, "lte": l <= r}[op]


def backtest(cond, rows, days):
    """Alerts over the last `days` candles, or None for an ambiguous case: the
    condition already holds on the day before the window (engines may or may
    not count it as a firing on the first day, and the task does not say), or
    two compared values tie within the API's rounding on some day."""
    closes = [c for _, c in rows]
    start = len(rows) - days
    try:
        if holds(cond, closes, start - 1):
            return None
        fired, out = False, []
        for i in range(start, len(rows)):
            h = holds(cond, closes, i)
            if h and not fired:
                out.append(rows[i][0])
            fired = bool(h)
        return out
    except Tie:
        return None


def between(values, q):
    """A level strictly between two observed values near quantile q, so no close equals it."""
    s = sorted(set(values))
    k = min(max(int(len(s) * q), 1), len(s) - 1)
    return round((s[k - 1] + s[k]) / 2, 10)


def cmp(left, op, right):
    return {"left": left, "op": op, "right": right}


P = {"price": {}}


def val(x):
    return {"value": x}


def sma_op(n):
    return {"indicator": {"name": "sma", "interval": "1day", "time_period": n}}


def stream_cases(symbols, warmable, multi):
    cases = []
    add = lambda cid, desc, syms, cond, n: cases.append(
        {"id": cid, "description": desc, "rule": {"name": cid, "symbols": syms, "condition": cond}, "expected_count": n})
    for s in symbols:
        add(f"LS-ALWAYS-{s}", "always true: one alert", [s], cmp(P, "gt", val(0)), 1)
        add(f"LS-NEVER-{s}", "never true: no alert", [s], cmp(P, "lt", val(0)), 0)
        add(f"LS-NEST-{s}", "nested all/any, true: one alert", [s],
            {"all": [{"any": [cmp(P, "lt", val(0)), cmp(P, "gt", val(0))]}, cmp(P, "lt", val(1e12))]}, 1)
        add(f"LS-NESTF-{s}", "nested all/any, false: no alert", [s],
            {"any": [{"all": [cmp(P, "gt", val(0)), cmp(P, "lt", val(0))]}, cmp(P, "gt", val(1e12))]}, 0)
        if s not in warmable:
            continue
        add(f"LS-RSI-{s}", "rsi 1min >= 0 once warmed up: one alert", [s],
            cmp({"indicator": {"name": "rsi", "interval": "1min", "time_period": 14}}, "gte", val(0)), 1)
        add(f"LS-BB-{s}", "bbands 5min upper >= lower: one alert", [s],
            cmp({"indicator": {"name": "bbands", "interval": "5min", "time_period": 20, "output": "upper_band"}}, "gte",
                {"indicator": {"name": "bbands", "interval": "5min", "time_period": 20, "output": "lower_band"}}), 1)
    for i in range(0, len(symbols), multi):
        chunk = symbols[i:i + multi]
        add(f"LS-MULTI-{i // multi}", f"one rule on {len(chunk)} symbols: one alert per symbol", chunk,
            cmp(P, "gt", val(0)), len(chunk))
    return cases


def daily_live_cases(symbols, chunk):
    cases = []
    for i in range(0, len(symbols), chunk):
        part = symbols[i:i + chunk]
        cases.append({"id": f"LD-{i // chunk}", "description": f"daily rule on {len(part)} instruments: one alert per symbol",
                      "rule": {"name": f"LD-{i // chunk}", "symbols": part,
                               "condition": {"all": [cmp(P, "gt", val(0)), cmp(sma_op(5), "gt", val(0))]}},
                      "expected_count": len(part)})
    return cases


def backtest_cases(series, days):
    cases = []
    for sym, rows in series.items():
        closes = [c for _, c in rows[-days:]]
        mid, lo, hi = between(closes, 0.5), between(closes, 0.2), between(closes, 0.8)
        rules = {
            "XA": ("price crosses above a level inside its range", cmp(P, "crosses_above", val(mid))),
            "XB": ("price crosses below a level inside its range", cmp(P, "crosses_below", val(mid))),
            "XS": ("price crosses above sma(10)", cmp(P, "crosses_above", sma_op(10))),
            "ALL": ("all: price above a level and above sma(20), re-arms", {"all": [cmp(P, "gt", val(lo)), cmp(P, "gt", sma_op(20))]}),
            "ANY": ("any: price outside a band, re-arms", {"any": [cmp(P, "lt", val(lo)), cmp(P, "gt", val(hi))]}),
        }
        for key, (desc, cond) in rules.items():
            expected = backtest(cond, rows, days)
            if expected is None:
                continue
            cid = f"LB-{key}-{sym}"
            cases.append({"id": cid, "description": f"{sym}: {desc}", "rule": {"name": cid, "symbols": [sym], "condition": cond},
                          "days": days, "expected": [{"symbol": sym, "date": d} for d in expected]})
    return cases


def write(path, sections, note):
    now = datetime.now(timezone.utc)
    doc = {"generated": now.date().isoformat(), "valid_until": (now + timedelta(days=1)).strftime("%Y-%m-%dT00:00:00Z"),
           "valid_note": note, "validation": [], "daily": [], "fundamentals": [], "stream": []}
    doc.update(sections)
    with open(path, "w") as f:
        json.dump(doc, f, indent=1)
    n = sum(len(v) for v in sections.values())
    print(f"{path}: {n} cases", file=sys.stderr)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", required=True, help="engine used to find ticking WebSocket symbols")
    ap.add_argument("--out", default=".")
    ap.add_argument("--probe", type=int, default=60, help="seconds to watch the WebSocket")
    ap.add_argument("--ws-limit", type=int, default=450,
                    help="symbols to probe; the plan refuses WebSocket subscriptions past about 500 per key")
    ap.add_argument("--stream-symbols", type=int, default=250)
    ap.add_argument("--multi", type=int, default=25, help="symbols per multi-symbol stream rule")
    ap.add_argument("--daily-symbols", type=int, default=1000)
    ap.add_argument("--backtest-symbols", type=int, default=150)
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--credits", type=int, default=400, help="REST credits per minute this script may use")
    ap.add_argument("--seed", type=int, default=12)
    args = ap.parse_args()
    key = os.environ.get("TD_API_KEY")
    if not key:
        sys.exit("TD_API_KEY is not set")
    td, rnd = TD(key, args.credits), random.Random(args.seed)

    crypto = [x["symbol"] for x in td.get("cryptocurrencies", currency_quote="USD")["data"]]
    fx_all = td.get("forex_pairs")["data"]
    forex = [x["symbol"] for x in fx_all if x["currency_group"] in ("Major", "Minor")]
    stocks = [x["symbol"] for ex in ("NASDAQ", "NYSE") for x in td.get("stocks", exchange=ex, type="Common Stock")["data"]
              if x.get("currency") == "USD"]
    etfs = [x["symbol"] for x in td.get("etfs", country="United States")["data"]]
    stocks, etfs = sorted(set(stocks)), sorted(set(etfs))

    nfx = min(len(forex), args.ws_limit // 3)
    candidates = rnd.sample(forex, nfx) + rnd.sample(crypto, min(len(crypto), args.ws_limit - nfx))
    ticking = probe_ticking(args.url.rstrip("/"), candidates, args.probe)
    print(f"{len(ticking)} of {len(candidates)} symbols ticked", file=sys.stderr)
    stream = sorted(ticking)[:args.stream_symbols]
    # Indicator rules only where /time_series has intraday candles to warm up from.
    warmable = set()
    for s in stream:
        doc = td.get("time_series", symbol=s, interval="1min", outputsize=30)
        if doc.get("status") != "error" and len(doc.get("values") or []) >= 30:
            warmable.add(s)
    print(f"{len(warmable)} of {len(stream)} stream symbols have 1min history", file=sys.stderr)
    write(os.path.join(args.out, "load_stream.json"), {"stream": stream_cases(stream, warmable, args.multi)},
          f"stream symbols ticked during a {args.probe} s probe at generation time; a quiet symbol can miss later")

    # Daily instruments: validated by fetching their candles, which also feeds the backtest reference.
    pool = (rnd.sample(stocks, min(len(stocks), args.daily_symbols * 6 // 10)) +
            rnd.sample(etfs, min(len(etfs), args.daily_symbols * 2 // 10)) +
            rnd.sample(crypto, min(len(crypto), args.daily_symbols * 15 // 100)) +
            rnd.sample(forex, min(len(forex), args.daily_symbols // 20)))
    need = args.days + 25
    series = {}
    for i, s in enumerate(pool):
        rows = daily_closes(td, s, need)
        if rows and len({c for _, c in rows}) > 5:
            series[s] = rows
        if i % 100 == 99:
            print(f"daily candles: {i + 1}/{len(pool)} fetched, {len(series)} usable", file=sys.stderr)
    usable = sorted(series)
    write(os.path.join(args.out, "load_daily_live.json"), {"stream": daily_live_cases(usable, 50)},
          "live daily rules on instruments that had daily candles at generation time")
    picked = rnd.sample(usable, min(len(usable), args.backtest_symbols))
    write(os.path.join(args.out, "load_backtest.json"),
          {"daily": backtest_cases({s: series[s] for s in sorted(picked)}, args.days)},
          "closed daily candles; crypto and forex windows shift at 00:00 UTC, stock windows with the next trading day")


if __name__ == "__main__":
    main()
