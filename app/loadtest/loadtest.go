// Package loadtest drives the real engine in-process with many users, rules
// and symbols and a tick flood, and reports throughput, alert latency and
// memory over time.
package loadtest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"events/app/alert"
	"events/app/engine"
	"events/app/feed"
	"events/app/market"
	"events/app/platform/sqlite"
	"events/app/rule"
	"events/app/store"
	tdfeed "events/internal/feed"
	"events/internal/stats"
)

type Config struct {
	Users      int
	Rules      int
	Symbols    int
	IndShare   float64 // share of rules that use an indicator
	Rate       int     // ticks per second; 0 floods as fast as the engine accepts
	Duration   time.Duration
	Batch      int    // ticks per Ingest call in direct and sync modes
	Mode       string // direct, sync (wait for commit like /eval/ticks) or ws (simulated WebSocket feed)
	Shards     int
	DB         string
	Storm      int // rules on one symbol that all fire on the same tick, every StormEvery
	StormEvery time.Duration
	Churn      int // rules removed and added per second
	Vol        float64
	Log        *slog.Logger
}

const stormSymbol = "STORM"

type run struct {
	cfg  Config
	out  io.Writer
	eng  *engine.Engine
	syms []string

	ticks  atomic.Int64
	alerts atomic.Int64
	storms atomic.Int64
	// stormAt is when the last storm tick was sent, on the monotonic clock since t0.
	stormAt atomic.Int64
	t0      time.Time
	stormLt stats.Hist
	syncLt  stats.Hist
	fetches atomic.Int64

	mu    sync.Mutex
	rules []*rule.Rule
	rng   *rand.Rand
	seq   int
}

// Run executes one load test and writes the report to out.
func Run(ctx context.Context, cfg Config, out io.Writer) error {
	if cfg.Shards <= 0 {
		cfg.Shards = runtime.NumCPU()
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 1
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	if cfg.StormEvery <= 0 {
		cfg.StormEvery = time.Second
	}
	dbPath := cfg.DB
	if dbPath == "" {
		dir, err := os.MkdirTemp("", "loadtest")
		if err != nil {
			return err
		}
		defer func() { _ = os.RemoveAll(dir) }()
		dbPath = filepath.Join(dir, "load.db")
	}
	db, err := sqlite.Open(dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	r := &run{cfg: cfg, out: out, rng: rand.New(rand.NewPCG(1, 2)), t0: time.Now()}
	r.eng = engine.New(store.NewSQLite(db), cfg.Log, cfg.Shards)
	r.eng.Candles = &fakeCandles{n: &r.fetches}
	r.eng.OnAlerts = r.onAlerts
	r.eng.Start()
	defer r.eng.Stop()

	for i := range cfg.Symbols {
		r.syms = append(r.syms, "SYM"+strconv.Itoa(i))
	}
	began := time.Now()
	r.mu.Lock()
	for range cfg.Rules {
		r.addRule()
	}
	r.mu.Unlock()
	for i := range cfg.Storm {
		ru := mustBuild(fmt.Sprintf(`{"symbols":[%q],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":100}}}`, stormSymbol))
		ru.ID = "storm" + strconv.Itoa(i)
		r.eng.AddRule(r.user(i), ru, nil)
	}
	r.eng.Sync()
	r.printf("setup: %d users, %d rules (+%d storm) on %d symbols, %.0f%% indicator rules, %d shards, mode %s, GOGC=%s: %v\n",
		cfg.Users, cfg.Rules, cfg.Storm, cfg.Symbols, cfg.IndShare*100, cfg.Shards, cfg.Mode, gogc(), time.Since(began).Round(time.Millisecond))

	ctx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()
	var wg sync.WaitGroup
	if cfg.Churn > 0 {
		wg.Add(1)
		go func() { defer wg.Done(); r.churn(ctx) }()
	}
	wg.Add(1)
	go func() { defer wg.Done(); r.report(ctx) }()

	start := time.Now()
	switch cfg.Mode {
	case "ws":
		err = r.ws(ctx)
	default:
		r.direct(ctx)
	}
	r.eng.Sync()
	sent := r.ticks.Load()
	if cfg.Mode == "ws" {
		sent = r.eng.Stats().Ticks
	}
	elapsed := time.Since(start)
	cancel()
	wg.Wait()

	r.printf("ticks: %d in %v = %.0f ticks/s (target %d/s)\n", sent, elapsed.Round(time.Millisecond), float64(sent)/elapsed.Seconds(), cfg.Rate)
	r.printf("alerts: %d (storm %d), warm-up fetches: %d\n", r.alerts.Load(), r.storms.Load(), r.fetches.Load())
	r.printf("alert latency receipt->committed (engine, monotonic clock): %s\n", fmtSummary(r.eng.Stats().Latency))
	if cfg.Storm > 0 {
		r.printf("storm latency (%d alerts per tick): %s\n", cfg.Storm, fmtSummary(r.stormLt.Summary()))
	}
	if cfg.Mode == "sync" {
		r.printf("sync ingest (batch %d) latency: %s\n", cfg.Batch, fmtSummary(r.syncLt.Summary()))
	}
	{
		s := r.eng.Stats()
		r.printf("engine: %d ticks, %d commits (%.0f/s), %d alerts, %d state rows written, commit time %s\n",
			s.Ticks, s.Commits, float64(s.Commits)/elapsed.Seconds(), s.Alerts, s.StateRows, fmtSummary(s.Commit))
	}
	return err
}

func (r *run) printf(format string, args ...any) {
	_, _ = fmt.Fprintf(r.out, format, args...)
}

func gogc() string {
	if v := os.Getenv("GOGC"); v != "" {
		return v
	}
	return "100 (default)"
}

func fmtSummary(s stats.Summary) string {
	d := func(ns int64) string { return time.Duration(ns).Round(time.Microsecond).String() }
	return fmt.Sprintf("n=%d p50=%s p90=%s p99=%s p999=%s max=%s", s.Count, d(s.P50), d(s.P90), d(s.P99), d(s.P999), d(s.Max))
}

func (r *run) onAlerts(as []alert.Alert) {
	now := time.Now()
	for i := range as {
		if as[i].Symbol == stormSymbol {
			lat := now.Sub(as[i].TriggeredAt).Nanoseconds()
			if at := r.stormAt.Load(); at != 0 {
				lat = now.Sub(r.t0).Nanoseconds() - at
			}
			r.stormLt.Record(lat)
			r.storms.Add(1)
		}
	}
	r.alerts.Add(int64(len(as)))
}

func (r *run) user(i int) string { return "user" + strconv.Itoa(i%max(r.cfg.Users, 1)) }

// pick favours low symbol indices so a few symbols carry many rules, as on a real market.
func (r *run) pick() string {
	u := r.rng.Float64()
	return r.syms[int(float64(len(r.syms))*u*u)]
}

func mustBuild(body string) *rule.Rule {
	ru, err := rule.Parse([]byte(body))
	if err != nil {
		panic(err)
	}
	return ru
}

// addRule creates one random rule; the caller holds r.mu.
func (r *run) addRule() {
	syms := []string{r.pick()}
	if r.rng.IntN(10) == 0 {
		syms = append(syms, r.pick(), r.pick())
	}
	base := tdfeed.SimBase(syms[0])
	lvl := func() float64 { return base * (1 + (r.rng.Float64()-0.5)*0.02) }
	var cond string
	if r.rng.Float64() < r.cfg.IndShare {
		p := 5 + r.rng.IntN(30)
		switch r.rng.IntN(5) {
		case 0:
			cond = fmt.Sprintf(`{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1min","time_period":%d}}}`, p)
		case 1:
			cond = fmt.Sprintf(`{"left":{"price":{}},"op":"crosses_below","right":{"indicator":{"name":"ema","interval":"5min","time_period":%d}}}`, p)
		case 2:
			cond = fmt.Sprintf(`{"left":{"indicator":{"name":"rsi","interval":"1min","time_period":%d}},"op":"gt","right":{"value":%d}}`, p, 55+r.rng.IntN(20))
		case 3:
			cond = `{"left":{"indicator":{"name":"macd","interval":"1min","output":"macd_hist"}},"op":"crosses_above","right":{"value":0}}`
		default:
			cond = fmt.Sprintf(`{"all":[{"left":{"price":{}},"op":"gt","right":{"value":%.4f}},{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"bbands","interval":"1min","output":"middle_band"}}}]}`, lvl())
		}
	} else {
		ops := [...]string{"crosses_above", "crosses_below", "gt", "lt"}
		cond = fmt.Sprintf(`{"left":{"price":{}},"op":%q,"right":{"value":%.4f}}`, ops[r.rng.IntN(len(ops))], lvl())
	}
	body := fmt.Sprintf(`{"name":"load","symbols":["%s"],"condition":%s}`, strings.Join(syms, `","`), cond)
	ru := mustBuild(body)
	r.seq++
	ru.ID = "r" + strconv.Itoa(r.seq)
	r.rules = append(r.rules, ru)
	r.eng.AddRule(r.user(r.seq), ru, nil)
}

func (r *run) churn(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		r.mu.Lock()
		for range r.cfg.Churn {
			if len(r.rules) == 0 {
				break
			}
			i := r.rng.IntN(len(r.rules))
			ru := r.rules[i]
			r.rules[i] = r.rules[len(r.rules)-1]
			r.rules = r.rules[:len(r.rules)-1]
			r.eng.RemoveRule(ru.ID, ru.Symbols)
			r.addRule()
		}
		r.mu.Unlock()
	}
}

// direct calls Engine.Ingest from one producer, like the WebSocket worker does.
func (r *run) direct(ctx context.Context) {
	walk := tdfeed.NewWalk(len(r.syms), r.vol(), 3)
	bases := make([]float64, len(r.syms))
	for i, s := range r.syms {
		bases[i] = tdfeed.SimBase(s)
	}
	pace := time.NewTicker(time.Millisecond)
	defer pace.Stop()
	start := time.Now()
	var sent int64
	var stormAt time.Time
	stormUp := false
	for ctx.Err() == nil {
		due := int64(1 << 62)
		if r.cfg.Rate > 0 {
			<-pace.C
			due = int64(float64(r.cfg.Rate) * time.Since(start).Seconds())
		}
		now := time.Now().UTC()
		if r.cfg.Storm > 0 && now.Sub(stormAt) >= r.cfg.StormEvery {
			stormAt, stormUp = now, !stormUp
			p := 99.0
			if stormUp {
				p = 101
			}
			r.stormAt.Store(time.Since(r.t0).Nanoseconds())
			r.ingest([]engine.Tick{{Symbol: stormSymbol, Price: p, TS: now, Recv: time.Now()}})
		}
		slice := time.Now().Add(5 * time.Millisecond)
		for sent < due && ctx.Err() == nil && time.Now().Before(slice) {
			n := int(min(int64(r.cfg.Batch), due-sent))
			batch := make([]engine.Tick, n)
			recv := time.Now()
			now = recv.UTC()
			for k := range batch {
				i, dev := walk.Next(len(r.syms))
				batch[k] = engine.Tick{Symbol: r.syms[i], Price: bases[i] * (1 + dev), TS: now, Recv: recv}
			}
			r.ingest(batch)
			sent += int64(n)
			r.ticks.Add(int64(n))
		}
	}
}

func (r *run) ingest(batch []engine.Tick) {
	if r.cfg.Mode != "sync" {
		_ = r.eng.Ingest(batch, false)
		return
	}
	t0 := time.Now()
	if err := r.eng.Ingest(batch, true); err != nil {
		r.cfg.Log.Error("ingest", "err", err)
	}
	r.syncLt.Record(time.Since(t0).Nanoseconds())
}

func (r *run) vol() float64 {
	if r.cfg.Vol > 0 {
		return r.cfg.Vol
	}
	return 0.0005
}

// ws runs the real feed worker against a local simulated Twelve Data server.
func (r *run) ws(ctx context.Context) error {
	sim := &tdfeed.Sim{Rate: r.cfg.Rate, Vol: r.vol()}
	if r.cfg.Storm > 0 {
		sim.Storm, sim.StormEvery = stormSymbol, r.cfg.StormEvery
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: sim}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()
	w := feed.NewWorker("ws://"+ln.Addr().String()+"/", r.eng, r.cfg.Log)
	w.Subscribe(append([]string{stormSymbol}, r.syms...))
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	<-done
	return nil
}

// report prints throughput and memory once per second.
func (r *run) report(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	start := time.Now()
	var lastTicks, lastAlerts int64
	r.printf("%6s %10s %9s %9s %9s %9s %6s %6s\n", "t", "ticks/s", "alerts/s", "heap MB", "live MB", "rss MB", "gcs", "gorout")
	live := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		ticks, alerts := r.ticks.Load(), r.alerts.Load()
		if r.cfg.Mode == "ws" {
			ticks = r.eng.Stats().Ticks
		}
		metrics.Read(live)
		r.printf("%6.0f %10d %9d %9.1f %9.1f %9.1f %6d %6d\n", time.Since(start).Seconds(),
			ticks-lastTicks, alerts-lastAlerts,
			float64(ms.HeapAlloc)/(1<<20), float64(live[0].Value.Uint64())/(1<<20), rssMB(), ms.NumGC, runtime.NumGoroutine())
		lastTicks, lastAlerts = ticks, alerts
	}
}

func rssMB() float64 {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	f := strings.Fields(string(b))
	if len(f) < 2 {
		return 0
	}
	pages, _ := strconv.ParseInt(f[1], 10, 64)
	return float64(pages*int64(os.Getpagesize())) / (1 << 20)
}

// fakeCandles serves synthetic history instantly so indicator rules are live
// from the first tick and warm-up requests can be counted.
type fakeCandles struct{ n *atomic.Int64 }

func (f *fakeCandles) Candles(_ context.Context, symbol, interval string, n int) ([]market.Candle, error) {
	f.n.Add(1)
	secs, _ := market.IntervalSeconds(interval)
	base := tdfeed.SimBase(symbol)
	end := market.Bucket(time.Now().Unix(), secs)
	rng := rand.New(rand.NewPCG(uint64(len(symbol)), uint64(n)))
	out := make([]market.Candle, n)
	for i := range out {
		c := base * (1 + (rng.Float64()-0.5)*0.01)
		out[i] = market.Candle{TS: end - int64(n-i)*secs, Open: c, High: c, Low: c, Close: c}
	}
	return out, nil
}
