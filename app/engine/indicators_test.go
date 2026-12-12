package engine

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"events/app/market"
	"events/app/platform/sqlite"
	"events/app/rule"
)

const baseTS = 1_800_000_000

func series(n int) []float64 {
	out := make([]float64, n)
	for k := range out {
		out[k] = 100 + 10*math.Sin(float64(k)*0.3) + 4*math.Sin(float64(k)*1.7)
	}
	return out
}

// candleTicks makes three ticks per candle whose last price is the close.
func candleTicks(sym string, closes []float64, from int, secs int64) []Tick {
	var out []Tick
	for k, c := range closes {
		start := baseTS + int64(from+k)*secs
		for _, p := range []struct {
			off   int64
			price float64
		}{{1, c + 0.5}, {secs / 2, c - 0.5}, {secs - 1, c}} {
			out = append(out, Tick{Symbol: sym, Price: p.price, TS: time.Unix(start+p.off, 0).UTC()})
		}
	}
	return out
}

type indCase struct {
	name, output string
	params       map[string]float64
}

var indCases = []indCase{
	{"sma", "", map[string]float64{"time_period": 5}},
	{"ema", "", map[string]float64{"time_period": 5}},
	{"rsi", "", map[string]float64{"time_period": 5}},
	{"roc", "", map[string]float64{"time_period": 4}},
	{"bbands", "upper_band", map[string]float64{"time_period": 5, "sd": 1.5}},
	{"bbands", "middle_band", map[string]float64{"time_period": 5}},
	{"bbands", "lower_band", map[string]float64{"time_period": 5}},
	{"macd", "macd", map[string]float64{"fast_period": 3, "slow_period": 6, "signal_period": 4}},
	{"macd", "macd_signal", map[string]float64{"fast_period": 3, "slow_period": 6, "signal_period": 4}},
	{"macd", "macd_hist", map[string]float64{"fast_period": 3, "slow_period": 6, "signal_period": 4}},
}

func (c indCase) operand(interval string) string {
	s := fmt.Sprintf(`{"indicator":{"name":%q,"interval":%q`, c.name, interval)
	if c.output != "" {
		s += fmt.Sprintf(`,"output":%q`, c.output)
	}
	keys := make([]string, 0, len(c.params))
	for k := range c.params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		s += fmt.Sprintf(`,%q:%v`, k, c.params[k])
	}
	return s + "}}"
}

func (c indCase) rule(interval, op string, thr float64) string {
	return fmt.Sprintf(`{"symbols":["EVAL:A"],"condition":{"left":%s,"op":%q,"right":{"value":%v}}}`, c.operand(interval), op, thr)
}

// values replays closes through the calculator, as an independent oracle.
func (c indCase) values(t *testing.T, closes []float64) (vals []float64, ok []bool) {
	t.Helper()
	calc, err := market.New(c.name, c.params)
	if err != nil {
		t.Fatal(err)
	}
	for _, cl := range closes {
		calc.Push(cl)
		v, k := calc.Value(c.output)
		vals, ok = append(vals, v), append(ok, k)
	}
	return vals, ok
}

// expectCrossings returns the timestamps of the ticks that must fire crosses_above:
// the first tick of candle k+1 for every k whose value crosses thr.
func expectCrossings(vals []float64, ok []bool, thr float64, secs int64) []int64 {
	var out []int64
	for k := 1; k < len(vals); k++ {
		if ok[k-1] && ok[k] && vals[k-1] <= thr && vals[k] > thr {
			out = append(out, baseTS+int64(k+1)*secs+1)
		}
	}
	return out
}

func median(vals []float64, ok []bool) float64 {
	var xs []float64
	for i, v := range vals {
		if ok[i] {
			xs = append(xs, v)
		}
	}
	sort.Float64s(xs)
	return xs[len(xs)/2]
}

func triggered(t *testing.T, db *sqlite.DB) []int64 {
	t.Helper()
	var out []int64
	for _, a := range alertsOf(t, db) {
		out = append(out, a.TriggeredAt.Unix())
	}
	return out
}

func TestIndicatorRulesFireWhenCandleCloses(t *testing.T) {
	const n = 120
	closes := series(n)
	for _, interval := range []struct {
		name string
		secs int64
	}{{"1min", 60}, {"5min", 300}, {"1h", 3600}} {
		for _, c := range indCases {
			t.Run(interval.name+"/"+c.name+"/"+c.output, func(t *testing.T) {
				vals, ok := c.values(t, closes)
				thr := median(vals, ok)
				want := expectCrossings(vals, ok, thr, interval.secs)
				if len(want) < 3 {
					t.Fatalf("scenario too weak: %d crossings", len(want))
				}
				db, e, repo := open(t, filepath.Join(t.TempDir(), "e.db"))
				defer func() { _ = db.Close() }()
				defer e.Stop()
				e.AddRule("u1", mustRule(t, repo, "r1", c.rule(interval.name, "crosses_above", thr)), nil)
				e.Sync()
				ticks := candleTicks("EVAL:A", closes, 0, interval.secs)
				ticks = append(ticks, Tick{Symbol: "EVAL:A", Price: 1, TS: time.Unix(baseTS+n*interval.secs+1, 0).UTC()})
				if err := e.Ingest(ticks, true); err != nil {
					t.Fatal(err)
				}
				if got := triggered(t, db); !slices.Equal(got, want) {
					t.Fatalf("fired at %v, want %v", got, want)
				}
			})
		}
	}
}

func TestIndicatorUnavailableUntilEnoughCandles(t *testing.T) {
	db, e, repo := open(t, filepath.Join(t.TempDir(), "e.db"))
	defer func() { _ = db.Close() }()
	defer e.Stop()
	r := `{"symbols":["EVAL:A"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1min","time_period":3}},"op":"gte","right":{"value":0}}}`
	e.AddRule("u1", mustRule(t, repo, "r1", r), nil)
	e.Sync()
	closes := []float64{1, 2, 3, 2, 3, 4}
	ticks := candleTicks("EVAL:A", closes, 0, 60)
	// rsi(3) needs 4 closed candles; the 4th closes with the first tick of candle 4.
	for i, tk := range ticks {
		if err := e.Ingest([]Tick{tk}, true); err != nil {
			t.Fatal(err)
		}
		fired := len(alertsOf(t, db)) > 0
		if want := tk.TS.Unix() >= baseTS+4*60; fired != want {
			t.Fatalf("tick %d (%v): fired=%v want %v", i, tk.TS.Unix()-baseTS, fired, want)
		}
	}
	if got := len(alertsOf(t, db)); got != 1 {
		t.Fatalf("want exactly one alert, got %d", got)
	}
}

func TestIndicatorIgnoresOpenCandle(t *testing.T) {
	db, e, repo := open(t, filepath.Join(t.TempDir(), "e.db"))
	defer func() { _ = db.Close() }()
	defer e.Stop()
	r := `{"symbols":["EVAL:A"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":50}}}`
	e.AddRule("u1", mustRule(t, repo, "r1", r), nil)
	e.Sync()
	in := func(sec int64, p float64) {
		t.Helper()
		if err := e.Ingest([]Tick{{Symbol: "EVAL:A", Price: p, TS: time.Unix(baseTS+sec, 0).UTC()}}, true); err != nil {
			t.Fatal(err)
		}
	}
	in(0, 10)
	in(60, 10)
	in(120, 1000)
	in(130, 1000)
	if got := len(alertsOf(t, db)); got != 0 {
		t.Fatalf("sma of closed candles is 10; open candle at 1000 must not count, got %d alerts", got)
	}
	in(180, 1000)
	if got := len(alertsOf(t, db)); got != 1 {
		t.Fatalf("sma(10, 1000)=505 > 50 should fire once candle 2 closed, got %d alerts", got)
	}
}

func TestRestartKeepsCandlesAndIndicators(t *testing.T) {
	const n = 700
	closes := series(n)
	rules := func(t *testing.T) []string {
		vals, ok := indCases[0].values(t, closes)
		smaThr := median(vals, ok)
		vals, ok = indCases[9].values(t, closes)
		return []string{
			indCases[0].rule("1min", "crosses_above", smaThr),
			indCases[9].rule("1min", "crosses_above", median(vals, ok)),
		}
	}
	all := candleTicks("EVAL:A", closes, 0, 60)
	all = append(all, Tick{Symbol: "EVAL:A", Price: 1, TS: time.Unix(baseTS+n*60+1, 0).UTC()})

	run := func(cut int) []int64 {
		path := filepath.Join(t.TempDir(), "e.db")
		db, e, repo := open(t, path)
		for i, r := range rules(t) {
			e.AddRule("u1", mustRule(t, repo, fmt.Sprintf("r%d", i), r), nil)
		}
		e.Sync()
		feed := func(e *Engine, ticks []Tick) {
			for len(ticks) > 0 {
				k := min(len(ticks), 150)
				if err := e.Ingest(ticks[:k], true); err != nil {
					t.Fatal(err)
				}
				ticks = ticks[k:]
			}
		}
		if cut > 0 {
			feed(e, all[:cut])
			e.Stop()
			_ = db.Close()
			before := len(alertsOfPath(t, path))
			db, e, repo = open(t, path)
			if err := e.Load(context.Background(), repo); err != nil {
				t.Fatal(err)
			}
			if after := len(alertsOfDB(t, db)); after != before {
				t.Fatalf("replay on load must not fire alerts: %d -> %d", before, after)
			}
			feed(e, all[cut:])
		} else {
			feed(e, all)
		}
		defer func() { _ = db.Close() }()
		defer e.Stop()
		var rows int
		if err := db.R.QueryRow(`SELECT max(n) FROM (SELECT count(*) AS n FROM candles GROUP BY interval)`).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if rows > histCap+2 {
			t.Fatalf("candle history not capped: %d rows", rows)
		}
		return triggered(t, db)
	}
	want := run(0)
	if len(want) < 6 {
		t.Fatalf("scenario too weak: %d alerts", len(want))
	}
	for _, cut := range []int{3 * 100, 3*100 + 1, 3 * 350, 3*650 + 2} {
		if got := run(cut); !slices.Equal(got, want) {
			t.Fatalf("cut %d: alerts differ from the uninterrupted run:\n got %v\nwant %v", cut, got, want)
		}
	}
}

func alertsOfPath(t *testing.T, path string) []int64 {
	t.Helper()
	db, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	return triggered(t, db)
}

func alertsOfDB(t *testing.T, db *sqlite.DB) []int64 { return triggered(t, db) }

type fakeSource struct {
	calls atomic.Int32
	n     atomic.Int32
	fetch func(symbol, interval string) []market.Candle
}

func (f *fakeSource) Candles(_ context.Context, symbol, interval string, n int) ([]market.Candle, error) {
	f.calls.Add(1)
	f.n.Store(int32(n))
	return f.fetch(symbol, interval), nil
}

func TestWarmUpSeedsRealSymbolsOncePerSymbolAndInterval(t *testing.T) {
	db, e, repo := open(t, filepath.Join(t.TempDir(), "e.db"))
	defer func() { _ = db.Close() }()
	src := &fakeSource{fetch: func(string, string) []market.Candle {
		var cs []market.Candle
		for k := 0; k < 10; k++ {
			cs = append(cs, market.Candle{TS: baseTS + int64(k)*60, Close: 100 + float64(k)})
		}
		return cs
	}}
	e.Candles = src
	defer e.Stop()
	hi := `{"symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":3}},"op":"gt","right":{"value":100}}}`
	lo := `{"symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":3}},"op":"lt","right":{"value":100}}}`
	other := `{"symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"ema","interval":"1min","time_period":4}},"op":"gt","right":{"value":100}}}`
	e.AddRule("u1", mustRule(t, repo, "r1", hi), nil)
	e.AddRule("u1", mustRule(t, repo, "r2", lo), nil)
	e.AddRule("u1", mustRule(t, repo, "r3", other), nil)
	e.Sync()

	ts := int64(baseTS + 10*60 + 5)
	deadline := time.Now().Add(5 * time.Second)
	for len(alertsOf(t, db)) < 2 && time.Now().Before(deadline) {
		if err := e.Ingest([]Tick{{Symbol: "BTC/USD", Price: 1, TS: time.Unix(ts, 0).UTC()}}, true); err != nil {
			t.Fatal(err)
		}
		ts++
		time.Sleep(5 * time.Millisecond)
	}
	if got := len(alertsOf(t, db)); got != 2 {
		t.Fatalf("want sma>100 and ema>100 alerts from warm-up candles, got %d", got)
	}
	if c := src.calls.Load(); c != 1 {
		t.Fatalf("fetches: %d, want one shared by the three rules", c)
	}
	if n := src.n.Load(); n != 200 {
		t.Fatalf("outputsize %d, want 200", n)
	}
	var rows int
	if err := db.R.QueryRow(`SELECT count(*) FROM candles`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("real symbol candles must not be stored: %d rows, %v", rows, err)
	}
}

func TestWarmUpMergesLocalCandles(t *testing.T) {
	iv := newIvState("BTC/USD", "1min", 60)
	iv.hist = []closeRec{{ts: 120, close: 7}, {ts: 180, close: 8}}
	ind := &rule.Indicator{Name: "sma", Params: map[string]float64{"time_period": 2}, Key: "k"}
	e := &calcEntry{ind: ind}
	iv.calcs = []*calcEntry{e}
	iv.seed([]market.Candle{{TS: 0, Close: 1}, {TS: 60, Close: 2}, {TS: 120, Close: 3}})
	want := []closeRec{{0, 1}, {60, 2}, {120, 3}, {180, 8}}
	if !slices.Equal(iv.hist, want) {
		t.Fatalf("hist %+v, want %+v", iv.hist, want)
	}
	if v, ok := e.val, e.ok; !ok || v != 5.5 {
		t.Fatalf("sma(3, 8) = (%v, %v), want 5.5", v, ok)
	}
}

func TestWarmUpAdoptsTheAPIGrid(t *testing.T) {
	iv := newIvState("AAPL", "1h", 3600)
	h := func(hh, mm int) int64 { return int64(hh*3600 + mm*60) }
	iv.lastTick = h(20, 5)
	iv.builder.Update(h(20, 5), 9)
	iv.hist = []closeRec{{ts: h(19, 0), close: 8}} // closed on the UTC grid before the warm-up came
	ind := &rule.Indicator{Name: "sma", Params: map[string]float64{"time_period": 2}, Key: "k"}
	e := &calcEntry{ind: ind}
	iv.calcs = []*calcEntry{e}
	iv.seed([]market.Candle{{TS: h(17, 30), Close: 1}, {TS: h(18, 30), Close: 3}})
	want := []closeRec{{h(17, 30), 1}, {h(18, 30), 3}}
	if !slices.Equal(iv.hist, want) {
		t.Fatalf("hist %+v, want only the API's :30 candles", iv.hist)
	}
	if c, ok := iv.builder.Open(); !ok || c.TS != h(19, 30) {
		t.Fatalf("open candle %+v, want the 19:30 one", c)
	}
	if closed, ok := iv.builder.Update(h(20, 30), 10); !ok || closed.TS != h(19, 30) {
		t.Fatalf("closed %+v: the next candle closes at 20:30", closed)
	}
}

func TestShorterWarmUpKeepsOlderHistory(t *testing.T) {
	iv := newIvState("BTC/USD", "1min", 60)
	var long, short []market.Candle
	for k := range 5 {
		long = append(long, market.Candle{TS: int64(k) * 60, Close: float64(k)})
	}
	short = append(short, long[3:]...)
	iv.seed(long)
	iv.seed(short)
	if len(iv.hist) != 5 {
		t.Fatalf("hist %+v: a later, shorter warm-up must not drop older candles", iv.hist)
	}
}
