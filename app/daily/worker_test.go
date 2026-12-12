package daily

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"events/app/datasource/twelvedata"
	"events/app/datasource/twelvedata/tdtest"
	"events/app/platform/sqlite"
	"events/app/rule"
	"events/app/store"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

type bar struct {
	date  string
	close float64
}

// fakeMarket serves /time_series (newest first, with today's open candle) and /earnings like Twelve Data.
type fakeMarket struct {
	mu       sync.Mutex
	clk      *clock
	candles  map[string][]bar
	earnings map[string]string
	hits     map[string]int
}

func (m *fakeMarket) add(sym, date string, close float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.candles[sym] = append(m.candles[sym], bar{date, close})
}

func (m *fakeMarket) hit(path string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hits[path]
}

func (m *fakeMarket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hits[r.URL.Path]++
	q := r.URL.Query()
	sym := q.Get("symbol")
	switch r.URL.Path {
	case "/time_series":
		rows, ok := m.candles[sym]
		if !ok {
			_, _ = io.WriteString(w, `{"code":400,"message":"**symbol** not found","status":"error"}`)
			return
		}
		rows = append(rows[:len(rows):len(rows)], bar{m.clk.now().UTC().Format(dayLayout), 1})
		if size, _ := strconv.Atoi(q.Get("outputsize")); size > 0 && size < len(rows) {
			rows = rows[len(rows)-size:]
		}
		vals := make([]map[string]string, 0, len(rows))
		for i := len(rows) - 1; i >= 0; i-- {
			vals = append(vals, map[string]string{"datetime": rows[i].date, "close": strconv.FormatFloat(rows[i].close, 'f', -1, 64)})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"values": vals, "status": "ok"})
	case "/earnings":
		doc, ok := m.earnings[sym]
		if !ok {
			_, _ = io.WriteString(w, `{"code":404,"message":"no earnings","status":"error"}`)
			return
		}
		_, _ = io.WriteString(w, doc)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

type harness struct {
	t      *testing.T
	db     *sqlite.DB
	rules  *rule.Repository
	mkt    *fakeMarket
	srv    *httptest.Server
	clk    *clock
	w      *Worker
	cancel context.CancelFunc
	done   chan struct{}
}

var start = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

// calendar returns n daily bars ending the day before start, one per calendar day, with the given closes at the end.
func calendar(n int, last ...float64) []bar {
	out := make([]bar, n)
	for i := range out {
		out[i] = bar{start.AddDate(0, 0, i-n).Format(dayLayout), 50 + float64(i%7)}
	}
	for i, c := range last {
		out[n-len(last)+i].close = c
	}
	return out
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "d.db"))
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, db: db, rules: rule.NewRepository(db), clk: &clock{t: start}}
	h.mkt = &fakeMarket{clk: h.clk, candles: map[string][]bar{}, earnings: map[string]string{}, hits: map[string]int{}}
	h.srv = httptest.NewServer(tdtest.Batch(h.mkt))
	t.Cleanup(func() {
		h.stop()
		h.srv.Close()
		_ = db.Close()
	})
	return h
}

// start runs a fresh worker (and client cache) on the stored rules, as the process does at startup.
func (h *harness) start() {
	h.t.Helper()
	h.load()
	h.run()
}

func (h *harness) load() {
	h.t.Helper()
	client := twelvedata.New(twelvedata.Config{BaseURL: h.srv.URL, APIKey: "k", Limiter: twelvedata.NewBudget(1000, 0), Now: h.clk.now})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	h.w = NewWorker(NewService(client, h.clk.now), NewRepository(store.NewSQLite(h.db)), log, Config{Tick: 2 * time.Millisecond, Now: h.clk.now})
	stored, err := h.rules.All(context.Background())
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.w.Load(context.Background(), stored); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) run() {
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel, h.done = cancel, make(chan struct{})
	go func() {
		defer close(h.done)
		h.w.Run(ctx)
	}()
}

func (h *harness) stop() {
	if h.cancel != nil {
		h.cancel()
		<-h.done
		h.cancel = nil
	}
}

var ruleSeq int

func (h *harness) create(user, body string) *rule.Rule {
	h.t.Helper()
	r, err := rule.Parse([]byte(body))
	if err != nil {
		h.t.Fatal(err)
	}
	if r.Mode != rule.Daily {
		r, err = rule.Build(rule.Request{Symbols: r.Symbols, Condition: json.RawMessage(`{"all":[` + string(r.Condition) + `,` + alwaysDaily + `]}`)})
		if err != nil {
			h.t.Fatal(err)
		}
	}
	ruleSeq++
	r.ID, r.CreatedAt = fmt.Sprintf("r_test%d", ruleSeq), h.clk.now()
	if err := h.rules.Insert(context.Background(), user, r); err != nil {
		h.t.Fatal(err)
	}
	h.w.Add(user, r)
	return r
}

type firedAlert struct {
	symbol, triggered string
	price             float64
	vals              map[string]any
}

func (h *harness) alerts(ruleID string) []firedAlert {
	h.t.Helper()
	rows, err := h.db.R.Query(`SELECT symbol, triggered_at, vals FROM alerts WHERE rule_id=? ORDER BY seq`, ruleID)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []firedAlert
	for rows.Next() {
		var a firedAlert
		var trig int64
		var vals string
		if err := rows.Scan(&a.symbol, &trig, &vals); err != nil {
			h.t.Fatal(err)
		}
		a.triggered = time.Unix(0, trig).UTC().Format(time.RFC3339)
		if err := json.Unmarshal([]byte(vals), &a.vals); err != nil {
			h.t.Fatal(err)
		}
		a.price, _ = a.vals["price"].(float64)
		out = append(out, a)
	}
	return out
}

// waitEvaluated waits until the (rule, symbol) was evaluated up to date.
func (h *harness) waitEvaluated(ruleID, sym, date string) {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var last string
		err := h.db.R.QueryRow(`SELECT last_date FROM daily_state WHERE rule_id=? AND symbol=?`, ruleID, sym).Scan(&last)
		if err == nil && last == date {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	h.t.Fatalf("rule %s on %s was not evaluated up to %s", ruleID, sym, date)
}

// nextDay moves the clock past the next 00:00 UTC poll and closes a candle for the day that ended.
func (h *harness) nextDay(closes map[string]float64) string {
	closedDay := h.clk.now().UTC().Format(dayLayout)
	for sym, c := range closes {
		h.mkt.add(sym, closedDay, c)
	}
	h.clk.set(h.clk.now().UTC().Truncate(24 * time.Hour).Add(24*time.Hour + 3*time.Minute))
	return closedDay
}

// alwaysDaily is true on every candle and makes a price rule a daily one (a price-only rule is a stream rule).
const alwaysDaily = `{"left":{"indicator":{"name":"sma","interval":"1day","time_period":2}},"op":"gt","right":{"value":0}}`

const (
	priceAbove100 = `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":100}}}`
	crossAbove100 = `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":100}}}`
)

func TestAlertAtCreationOnlyWhenTrueOnTheLatestCandle(t *testing.T) {
	h := newHarness(t)
	h.mkt.candles["BTC/USD"] = calendar(30, 120)
	h.mkt.candles["AAPL"] = calendar(30, 200)
	h.start()
	yes := h.create("u1", `{"symbols":["BTC/USD","AAPL"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`)
	no := h.create("u1", `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"lt","right":{"value":0}}}`)
	h.waitEvaluated(yes.ID, "BTC/USD", "2026-12-11")
	h.waitEvaluated(yes.ID, "AAPL", "2026-12-11")
	h.waitEvaluated(no.ID, "BTC/USD", "2026-12-11")

	got := h.alerts(yes.ID)
	if len(got) != 2 {
		t.Fatalf("always-true rule on two symbols: %d alerts, want 2: %+v", len(got), got)
	}
	for _, a := range got {
		want := map[string]float64{"BTC/USD": 120, "AAPL": 200}[a.symbol]
		if a.triggered != "2026-12-11T00:00:00Z" || a.price != want {
			t.Fatalf("alert %+v: want triggered_at 2026-12-11T00:00:00Z and the last close %v", a, want)
		}
	}
	if got := h.alerts(no.ID); len(got) != 0 {
		t.Fatalf("always-false rule fired: %+v", got)
	}
}

func TestCrossingAtCreationNeedsACrossOnTheLatestCandle(t *testing.T) {
	h := newHarness(t)
	h.mkt.candles["BTC/USD"] = calendar(30, 95, 105)
	h.mkt.candles["ETH/USD"] = calendar(30, 105, 106)
	h.start()
	crossed := h.create("u1", crossAbove100)
	above := h.create("u1", `{"symbols":["ETH/USD"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":100}}}`)
	h.waitEvaluated(crossed.ID, "BTC/USD", "2026-12-11")
	h.waitEvaluated(above.ID, "ETH/USD", "2026-12-11")
	if got := h.alerts(crossed.ID); len(got) != 1 {
		t.Fatalf("crossing on the latest candle: %d alerts, want 1", len(got))
	}
	if got := h.alerts(above.ID); len(got) != 0 {
		t.Fatalf("no crossing on the latest candle (already above the day before): %+v", got)
	}
}

func TestNewCandleFiresOncePerTransition(t *testing.T) {
	h := newHarness(t)
	h.mkt.candles["BTC/USD"] = calendar(30, 90)
	h.start()
	r := h.create("u1", priceAbove100)
	h.waitEvaluated(r.ID, "BTC/USD", "2026-12-11")
	if got := h.alerts(r.ID); len(got) != 0 {
		t.Fatalf("false at creation but fired: %+v", got)
	}
	want := 0
	for _, step := range []struct {
		close float64
		fires bool
	}{{110, true}, {120, false}, {90, false}, {130, true}} {
		d := h.nextDay(map[string]float64{"BTC/USD": step.close})
		h.waitEvaluated(r.ID, "BTC/USD", d)
		if step.fires {
			want++
		}
		got := h.alerts(r.ID)
		if len(got) != want {
			t.Fatalf("after close %v on %s: %d alerts, want %d", step.close, d, len(got), want)
		}
		if step.fires && got[want-1].triggered != d+"T00:00:00Z" {
			t.Fatalf("triggered_at %s, want the candle date %s", got[want-1].triggered, d)
		}
	}
}

func TestRestartNeitherRepeatsNorSkips(t *testing.T) {
	h := newHarness(t)
	h.mkt.candles["BTC/USD"] = calendar(30, 120)
	h.start()
	fired := h.create("u1", priceAbove100)
	r := h.create("u1", `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":125}}}`)
	h.waitEvaluated(r.ID, "BTC/USD", "2026-12-11")
	h.waitEvaluated(fired.ID, "BTC/USD", "2026-12-11")
	h.stop()

	h.nextDay(map[string]float64{"BTC/USD": 130})
	last := h.nextDay(map[string]float64{"BTC/USD": 140})
	h.start()
	h.waitEvaluated(r.ID, "BTC/USD", last)
	h.waitEvaluated(fired.ID, "BTC/USD", last)
	got := h.alerts(r.ID)
	if len(got) != 1 || got[0].triggered != "2026-12-12T00:00:00Z" {
		t.Fatalf("candles closed while down: alerts %+v, want one on 2026-12-12 (not skipped, not repeated on %s)", got, last)
	}
	if got := h.alerts(fired.ID); len(got) != 1 {
		t.Fatalf("rule true before and after the restart fired %d times, want 1", len(got))
	}

	h.stop()
	h.start()
	h.w.Sync()
	time.Sleep(50 * time.Millisecond)
	h.stop()
	if got := h.alerts(r.ID); len(got) != 1 {
		t.Fatalf("restart without new candles repeated alerts: %+v", got)
	}
}

func TestDeletedRuleStops(t *testing.T) {
	h := newHarness(t)
	h.mkt.candles["BTC/USD"] = calendar(30, 90)
	h.start()
	r := h.create("u1", priceAbove100)
	keep := h.create("u2", `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"lt","right":{"value":0}}}`)
	h.waitEvaluated(r.ID, "BTC/USD", "2026-12-11")
	if _, err := h.rules.Delete(context.Background(), "u1", r.ID); err != nil {
		t.Fatal(err)
	}
	h.w.Remove(r)
	h.w.Sync()
	d := h.nextDay(map[string]float64{"BTC/USD": 110})
	h.waitEvaluated(keep.ID, "BTC/USD", d)
	if got := h.alerts(r.ID); len(got) != 0 {
		t.Fatalf("deleted rule fired: %+v", got)
	}
	var n int
	if err := h.db.R.QueryRow(`SELECT COUNT(*) FROM daily_state WHERE rule_id=?`, r.ID).Scan(&n); err != nil || n != 0 {
		t.Fatalf("daily_state rows of the deleted rule: %d, %v", n, err)
	}
}

func TestRulesShareCredits(t *testing.T) {
	h := newHarness(t)
	syms := []string{"BTC/USD", "ETH/USD", "AAPL"}
	for _, s := range syms {
		h.mkt.candles[s] = calendar(450, 120)
	}
	h.mkt.earnings["AAPL"] = `{"earnings":[{"surprise_prc":6.5}]}`
	h.load()
	bodies := []string{
		`{"symbols":["BTC/USD","ETH/USD","AAPL"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":%d}}}`,
		`{"symbols":["BTC/USD","ETH/USD","AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":%d}}}`,
		`{"symbols":["AAPL","BTC/USD"],"condition":{"all":[{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":%d}},{"left":{"indicator":{"name":"sma","interval":"1day","time_period":20}},"op":"gt","right":{"value":0}}]}}`,
	}
	var rules []*rule.Rule
	for i := 0; i < 60; i++ {
		rules = append(rules, h.create(fmt.Sprintf("user%d", i), fmt.Sprintf(bodies[i%3], i%5)))
	}
	h.run()
	for _, r := range rules {
		for _, s := range r.Symbols {
			h.waitEvaluated(r.ID, s, "2026-12-11")
		}
	}
	if ts, earn := h.mkt.hit("/time_series"), h.mkt.hit("/earnings"); ts != len(syms) || earn != 2 {
		t.Fatalf("60 rules at creation: %d /time_series and %d /earnings calls, want %d and 2 (one per symbol, rsi and sma computed locally)", ts, earn, len(syms))
	}

	closes := map[string]float64{}
	for _, s := range syms {
		closes[s] = 130
	}
	d := h.nextDay(closes)
	for _, r := range rules {
		for _, s := range r.Symbols {
			h.waitEvaluated(r.ID, s, d)
		}
	}
	if ts, earn := h.mkt.hit("/time_series"), h.mkt.hit("/earnings"); ts != 2*len(syms) || earn != 4 {
		t.Fatalf("one new candle: %d /time_series and %d /earnings calls in total, want %d and 4", ts, earn, 2*len(syms))
	}
	if a := h.alerts(rules[2].ID); len(a) != 1 || a[0].vals["earnings.earnings.0.surprise_prc"] != 6.5 {
		t.Fatalf("field rule on AAPL (BTC/USD has no earnings, so false there): %+v", a)
	}
}

func TestSchedule(t *testing.T) {
	sat := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	mon := time.Date(2026, 12, 14, 0, 5, 0, 0, time.UTC)
	for _, tc := range []struct {
		now      time.Time
		weekends bool
		want     string
	}{
		{sat, true, "2026-12-11"},
		{sat, false, "2026-12-11"},
		{mon, true, "2026-12-13"},
		{mon, false, "2026-12-11"},
	} {
		if got := expectedLatest(tc.now, tc.weekends); got != tc.want {
			t.Errorf("expectedLatest(%s, weekends=%v) = %s, want %s", tc.now, tc.weekends, got, tc.want)
		}
	}
	w := NewWorker(nil, nil, nil, Config{CloseDelay: 2 * time.Minute})
	if got := w.nextClose(sat); !got.Equal(time.Date(2026, 12, 13, 0, 2, 0, 0, time.UTC)) {
		t.Errorf("nextClose(sat 10:00) = %s", got)
	}
	if got := w.nextClose(time.Date(2026, 12, 13, 0, 1, 0, 0, time.UTC)); !got.Equal(time.Date(2026, 12, 13, 0, 2, 0, 0, time.UTC)) {
		t.Errorf("nextClose(00:01) = %s", got)
	}
}

func TestHugeRuleCannotClaimTheInteractiveReserve(t *testing.T) {
	w := NewWorker(nil, nil, nil, Config{Now: time.Now})
	symbols := make([]string, 50)
	for i := range symbols {
		symbols[i] = "SYM" + strconv.Itoa(i)
	}
	body, _ := json.Marshal(map[string]any{"symbols": symbols, "condition": json.RawMessage(`{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"lt","right":{"value":30}}`)})
	r, err := rule.Parse(body)
	if err != nil {
		t.Fatal(err)
	}
	r.ID = "r1"
	go w.Add("u", r)
	(<-w.cmds)()
	urgent := 0
	for _, s := range w.symbols {
		if s.urgent {
			urgent++
		}
	}
	if urgent != maxUrgentPerRule || len(w.symbols) != 50 {
		t.Fatalf("urgent=%d symbols=%d", urgent, len(w.symbols))
	}
}
