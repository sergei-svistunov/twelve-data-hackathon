package news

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

	"events/app/daily"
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

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type item struct {
	id, title string
	at        time.Time
}

// fakeAPI serves /press_releases (newest first, ten at most, with the large HTML body the API sends) and daily /time_series.
type fakeAPI struct {
	mu     sync.Mutex
	clk    *clock
	news   map[string][]item
	closes map[string]float64
	hits   map[string]int
}

func (f *fakeAPI) publish(sym, id, title string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.news[sym] = append(f.news[sym], item{id, title, at})
}

func (f *fakeAPI) hit(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hits[key]
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sym := r.URL.Query().Get("symbol")
	f.hits[r.URL.Path]++
	f.hits[r.URL.Path+"|"+sym]++
	switch r.URL.Path {
	case "/press_releases":
		items, ok := f.news[sym]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":404,"message":"**symbol** or **figi** parameter is missing or invalid.","status":"error"}`)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		out := []map[string]any{}
		for i := len(items) - 1 - (page-1)*twelvedata.NewsPageSize; i >= 0 && len(out) < twelvedata.NewsPageSize; i-- {
			it := items[i]
			out = append(out, map[string]any{"id": it.id, "datetime": it.at.UTC().Format(time.RFC3339), "title": it.title,
				"body": "<p>long html</p>", "style": "", "language": []string{"en"}, "source": "Wire", "subjects": []string{}})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"press_releases": out, "status": "ok", "pagination": map[string]int{"current_page": 1, "per_page": 10}})
	case "/time_series":
		c, ok := f.closes[sym]
		if !ok {
			_, _ = io.WriteString(w, `{"code":400,"message":"**symbol** not found","status":"error"}`)
			return
		}
		today := f.clk.now().UTC().Truncate(24 * time.Hour)
		vals := []map[string]string{}
		for i := 0; i < 30; i++ {
			vals = append(vals, map[string]string{"datetime": today.AddDate(0, 0, -i).Format("2006-01-02"), "close": strconv.FormatFloat(c, 'f', -1, 64)})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"values": vals, "status": "ok"})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

type harness struct {
	t      *testing.T
	db     *sqlite.DB
	rules  *rule.Repository
	api    *fakeAPI
	srv    *httptest.Server
	clk    *clock
	w      *Worker
	cancel context.CancelFunc
	done   chan struct{}
}

var start = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

const interval = 2 * time.Minute

func newHarness(t *testing.T) *harness {
	t.Helper()
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "n.db"))
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, db: db, rules: rule.NewRepository(db), clk: &clock{t: start}}
	h.api = &fakeAPI{clk: h.clk, news: map[string][]item{}, closes: map[string]float64{}, hits: map[string]int{}}
	h.srv = httptest.NewServer(tdtest.Batch(h.api))
	t.Cleanup(func() {
		h.stop()
		h.srv.Close()
		_ = db.Close()
	})
	return h
}

// start runs a fresh worker on the stored rules, as the process does at startup.
func (h *harness) start() {
	h.t.Helper()
	client := twelvedata.New(twelvedata.Config{BaseURL: h.srv.URL, APIKey: "k", Limiter: twelvedata.NewBudget(10000, 0), Now: h.clk.now})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	h.w = NewWorker(client, daily.NewService(client, h.clk.now), NewRepository(store.NewSQLite(h.db)), log,
		Config{Rate: 6000, MinInterval: interval, Tick: 2 * time.Millisecond, Now: h.clk.now})
	stored, err := h.rules.All(context.Background())
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.w.Load(context.Background(), stored); err != nil {
		h.t.Fatal(err)
	}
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
	ruleSeq++
	r.ID, r.CreatedAt = fmt.Sprintf("r_news%d", ruleSeq), h.clk.now()
	if err := h.rules.Insert(context.Background(), user, r); err != nil {
		h.t.Fatal(err)
	}
	h.w.Add(user, r)
	return r
}

// round moves the clock to the next poll of every symbol and waits until all of them were polled and applied.
func (h *harness) round() {
	h.t.Helper()
	h.clk.add(interval)
	h.settle()
}

func (h *harness) settle() {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		idle := make(chan bool)
		h.w.cmds <- func() {
			now := h.w.cfg.Now()
			ok := true
			for _, s := range h.w.symbols {
				if s.busy || !s.due.After(now) {
					ok = false
				}
			}
			idle <- ok
		}
		if <-idle {
			return
		}
		time.Sleep(time.Millisecond)
	}
	h.t.Fatal("polls did not finish")
}

type fired struct {
	symbol    string
	triggered time.Time
	vals      map[string]any
}

func (h *harness) alerts(ruleID string) []fired {
	h.t.Helper()
	rows, err := h.db.R.Query(`SELECT symbol, triggered_at, vals FROM alerts WHERE rule_id=? ORDER BY seq`, ruleID)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []fired
	for rows.Next() {
		var a fired
		var trig int64
		var vals string
		if err := rows.Scan(&a.symbol, &trig, &vals); err != nil {
			h.t.Fatal(err)
		}
		a.triggered = time.Unix(0, trig).UTC()
		if err := json.Unmarshal([]byte(vals), &a.vals); err != nil {
			h.t.Fatal(err)
		}
		out = append(out, a)
	}
	return out
}

const anyNews = `{"symbols":["AAPL"],"condition":{"left":{"news":{}},"op":"gt","right":{"value":0}}}`

func TestFiresOncePerFreshItem(t *testing.T) {
	h := newHarness(t)
	h.api.publish("AAPL", "old1", "Old story", start.Add(-48*time.Hour))
	h.api.publish("AAPL", "old2", "Older story published late", start.Add(-time.Minute))
	h.start()
	r := h.create("u1", anyNews)
	h.settle()
	if a := h.alerts(r.ID); len(a) != 0 {
		t.Fatalf("items published before the rule fired: %+v", a)
	}

	pub := start.Add(30 * time.Second)
	h.api.publish("AAPL", "n1", "Apple unveils a thing", pub)
	h.round()
	a := h.alerts(r.ID)
	if len(a) != 1 || a[0].vals["news_id"] != "n1" || a[0].vals["title"] != "Apple unveils a thing" ||
		a[0].vals["published_at"] != "2026-12-12T10:00:30Z" || !a[0].triggered.Equal(pub) {
		t.Fatalf("one fresh item: %+v", a)
	}
	h.round()
	if a := h.alerts(r.ID); len(a) != 1 {
		t.Fatalf("the same item fired again: %+v", a)
	}

	h.api.publish("AAPL", "n2", "Second", start.Add(3*time.Minute))
	h.api.publish("AAPL", "n3", "Third", start.Add(3*time.Minute))
	h.round()
	a = h.alerts(r.ID)
	if len(a) != 3 || a[1].vals["news_id"] == a[2].vals["news_id"] {
		t.Fatalf("two fresh items published in the same minute must fire twice: %+v", a)
	}
}

func TestBurstReadsMorePages(t *testing.T) {
	h := newHarness(t)
	h.api.publish("AAPL", "old", "Old", start.Add(-time.Hour))
	h.start()
	r := h.create("u1", anyNews)
	h.settle()
	for i := 0; i < 25; i++ {
		h.api.publish("AAPL", fmt.Sprintf("n%02d", i), "Story", start.Add(time.Duration(i+1)*time.Second))
	}
	before := h.api.hit("/press_releases")
	h.round()
	if got := h.api.hit("/press_releases") - before; got != 3 {
		t.Fatalf("25 fresh items: %d pages read, want 3", got)
	}
	if a := h.alerts(r.ID); len(a) != 25 || a[0].vals["news_id"] != "n00" || a[24].vals["news_id"] != "n24" {
		t.Fatalf("25 fresh items over three pages, oldest first: %d alerts", len(a))
	}
	before = h.api.hit("/press_releases")
	h.round()
	if got := h.api.hit("/press_releases") - before; got != 1 || len(h.alerts(r.ID)) != 25 {
		t.Fatalf("nothing new: %d pages read, %d alerts", got, len(h.alerts(r.ID)))
	}
}

func TestRestartDoesNotRepeat(t *testing.T) {
	h := newHarness(t)
	h.api.publish("AAPL", "old", "Old", start.Add(-time.Hour))
	h.start()
	r := h.create("u1", anyNews)
	h.api.publish("AAPL", "n1", "Fresh", start.Add(time.Second))
	h.settle()
	if a := h.alerts(r.ID); len(a) != 1 {
		t.Fatalf("before restart: %+v", a)
	}
	h.stop()

	h.start()
	h.settle()
	h.round()
	if a := h.alerts(r.ID); len(a) != 1 {
		t.Fatalf("restart repeated an alert: %+v", a)
	}
	h.api.publish("AAPL", "n2", "After restart", h.clk.now())
	h.round()
	if a := h.alerts(r.ID); len(a) != 2 || a[1].vals["news_id"] != "n2" {
		t.Fatalf("after restart: %+v", a)
	}
}

func TestRulesShareOnePollPerSymbol(t *testing.T) {
	h := newHarness(t)
	syms := []string{"AAPL", "MSFT", "BTC/USD"}
	for _, s := range syms {
		h.api.news[s] = nil
	}
	h.start()
	var rules []*rule.Rule
	for i := 0; i < 30; i++ {
		rules = append(rules, h.create(fmt.Sprintf("user%d", i), `{"symbols":["AAPL","MSFT","BTC/USD"],"condition":{"left":{"news":{}},"op":"gt","right":{"value":0}}}`))
	}
	h.w.Sync()
	h.settle()
	h.api.publish("MSFT", "m1", "Microsoft announces quarterly dividend", h.clk.now().Add(time.Second))
	h.round()
	h.round()
	if got := h.api.hit("/press_releases"); got != 3*len(syms) {
		t.Fatalf("30 rules on %d symbols over 3 rounds: %d polls, want %d (one per symbol per round)", len(syms), got, 3*len(syms))
	}
	for _, r := range rules {
		if a := h.alerts(r.ID); len(a) != 1 || a[0].symbol != "MSFT" {
			t.Fatalf("rule %s: %+v", r.ID, a)
		}
	}
}

func TestIntervalGrowsWithSymbols(t *testing.T) {
	w := NewWorker(nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{Rate: 100})
	for i := 0; i < 500; i++ {
		w.symbol(fmt.Sprintf("S%d", i), start)
	}
	if d := w.interval(); d != 5*time.Minute {
		t.Fatalf("500 symbols at 100 polls per minute: interval %v, want 5m", d)
	}
	w.symbols = map[string]*symbol{}
	if d := w.interval(); d != 2*time.Minute {
		t.Fatalf("few symbols: interval %v, want the 2m minimum", d)
	}
}

func TestFilterAndDailyData(t *testing.T) {
	h := newHarness(t)
	h.api.news["MSFT"] = nil
	h.api.closes["MSFT"] = 400
	h.start()
	cheap := h.create("u1", `{"symbols":["MSFT","NOPE"],"condition":{"all":[{"left":{"news":{"contains":"dividend"}},"op":"gt","right":{"value":0}},{"left":{"price":{}},"op":"lt","right":{"value":300}}]}}`)
	div := h.create("u1", `{"symbols":["MSFT"],"condition":{"all":[{"left":{"news":{"contains":"dividend"}},"op":"gt","right":{"value":0}},{"left":{"price":{}},"op":"gt","right":{"value":300}}]}}`)
	plain := h.create("u2", `{"symbols":["MSFT"],"condition":{"left":{"news":{}},"op":"gt","right":{"value":0}}}`)
	h.settle()
	if h.api.hit("/time_series") != 0 {
		t.Fatal("daily data fetched without fresh news")
	}
	h.api.publish("MSFT", "x1", "Microsoft opens an office", h.clk.now().Add(time.Second))
	h.api.publish("MSFT", "x2", "Microsoft announces quarterly Dividend", h.clk.now().Add(2*time.Second))
	h.round()
	if a := h.alerts(div.ID); len(a) != 1 || a[0].vals["news_id"] != "x2" || a[0].vals["price"] != 400.0 {
		t.Fatalf("dividend news while price > 300: %+v", a)
	}
	if a := h.alerts(plain.ID); len(a) != 2 || a[0].vals["price"] != nil {
		t.Fatalf("a rule without daily data gets every item and no price: %+v", a)
	}
	if a := h.alerts(cheap.ID); len(a) != 0 {
		t.Fatalf("price is not below 300: %+v", a)
	}
	if got := h.api.hit("/time_series"); got != 1 {
		t.Fatalf("two rules with fresh items on one symbol: %d /time_series calls, want 1", got)
	}
	h.api.mu.Lock()
	h.api.closes["MSFT"] = 200
	h.api.mu.Unlock()
	h.round()
	if a := h.alerts(cheap.ID); len(a) != 0 {
		t.Fatalf("an item evaluated once must not fire later when the price changes: %+v", a)
	}
	if h.api.hit("/press_releases|NOPE") != 1 {
		t.Fatalf("an unknown symbol is retried in an hour, not every round: %d polls", h.api.hit("/press_releases|NOPE"))
	}
}

func TestDeletedRuleStops(t *testing.T) {
	h := newHarness(t)
	h.api.news["AAPL"] = nil
	h.start()
	r := h.create("u1", anyNews)
	h.settle()
	h.w.Remove(r)
	h.w.Sync()
	h.api.publish("AAPL", "n1", "Fresh", h.clk.now().Add(time.Second))
	h.round()
	if a := h.alerts(r.ID); len(a) != 0 {
		t.Fatalf("deleted rule fired: %+v", a)
	}
	var n int
	if err := h.db.R.QueryRow(`SELECT count(*) FROM news_state WHERE rule_id=?`, r.ID).Scan(&n); err != nil || n != 0 {
		t.Fatalf("state left behind: %d %v", n, err)
	}
}

func TestRemember(t *testing.T) {
	var seen []string
	for i := 0; i < 100; i++ {
		seen = Remember(seen, []twelvedata.NewsItem{{ID: strconv.Itoa(i)}})
	}
	if len(seen) != maxSeen || seen[0] != "99" || seen[maxSeen-1] != strconv.Itoa(100-maxSeen) {
		t.Fatalf("seen keeps the newest %d ids: %v", maxSeen, seen)
	}
}
