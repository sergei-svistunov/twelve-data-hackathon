package engine

import (
	"context"
	"errors"
	"events/app/rule"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestTriggeredAtIsArrivalForFeedAndTimestampForEval(t *testing.T) {
	db, e, repo := open(t, filepath.Join(t.TempDir(), "e.db"))
	defer func() { _ = db.Close() }()
	defer e.Stop()
	gt := `{"symbols":["%s"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":10}}}`
	e.AddRule("u1", mustRule(t, repo, "ws", fmt.Sprintf(gt, "BTC/USD")), nil)
	e.AddRule("u1", mustRule(t, repo, "ev", fmt.Sprintf(gt, "EVAL:A")), nil)
	e.Sync()
	minute := time.Unix(1_800_000_000, 0).UTC().Truncate(time.Minute)
	recv := minute.Add(42*time.Second + 123456789*time.Nanosecond)
	if err := e.Ingest([]Tick{{Symbol: "BTC/USD", Price: 11, TS: minute, Recv: recv}}, true); err != nil {
		t.Fatal(err)
	}
	evalTS := minute.Add(7 * time.Second)
	if err := e.Ingest([]Tick{{Symbol: "EVAL:A", Price: 11, TS: evalTS}}, true); err != nil {
		t.Fatal(err)
	}
	got := map[string]time.Time{}
	for _, a := range alertsOf(t, db) {
		got[a.RuleID] = a.TriggeredAt
	}
	if want := recv.Truncate(time.Millisecond); !got["ws"].Equal(want) {
		t.Fatalf("feed tick: triggered_at %v, want the arrival time %v", got["ws"], want)
	}
	if !got["ev"].Equal(evalTS) {
		t.Fatalf("eval tick: triggered_at %v, want tick timestamp %v", got["ev"], evalTS)
	}
}

func TestThresholdRefiresAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "e.db")
	db, e, repo := open(t, path)
	r := mustRule(t, repo, "r1", `{"symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":10}}}`)
	e.AddRule("u1", r, nil)
	e.Sync()
	if err := e.Ingest([]Tick{tick("EVAL:A", 11, 0), tick("EVAL:A", 9, 1)}, true); err != nil {
		t.Fatal(err)
	}
	e.Stop()
	_ = db.Close()

	db, e, repo = open(t, path)
	defer func() { _ = db.Close() }()
	defer e.Stop()
	if err := load(e, db, repo); err != nil {
		t.Fatal(err)
	}
	if err := e.Ingest([]Tick{tick("EVAL:A", 12, 2)}, true); err != nil {
		t.Fatal(err)
	}
	if got := len(alertsOf(t, db)); got != 2 {
		t.Fatalf("the condition went false before the restart, so it must fire again: %d alerts", got)
	}
}

func TestSymbolStateReleasedWithLastRule(t *testing.T) {
	db, e, repo := open(t, filepath.Join(t.TempDir(), "e.db"))
	defer func() { _ = db.Close() }()
	defer e.Stop()
	r := mustRule(t, repo, "r1", `{"symbols":["AAA","BBB"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1min","time_period":3}}}}`)
	e.AddRule("u1", r, nil)
	e.Sync()
	if err := e.Ingest([]Tick{tick("AAA", 1, 0), tick("BBB", 1, 0), tick("CCC", 1, 0)}, true); err != nil {
		t.Fatal(err)
	}
	count := func() int {
		n := 0
		for _, s := range e.shards {
			n += len(s.syms)
		}
		return n
	}
	if got := count(); got != 2 {
		t.Fatalf("symbols with state: %d, want 2 (a real symbol without rules keeps none)", got)
	}
	e.RemoveRule(r.ID, r.Symbols)
	e.Sync()
	if got := count(); got != 0 {
		t.Fatalf("symbols with state after removing the last rule: %d", got)
	}
}

func TestWarmUpPrefersSymbolsWithMoreRules(t *testing.T) {
	w := newWarmer(&Engine{})
	for sym, n := range map[string]int{"A": 1, "B": 5, "C": 3} {
		w.rules(sym, n)
		w.request(nil, sym, "1min", 200)
	}
	w.request(nil, "C", "5min", 200)
	w.cancel("C", "5min")
	var order []string
	for {
		k, r, _ := w.next()
		if r == nil {
			break
		}
		order = append(order, k.symbol+"/"+k.interval)
	}
	if want := []string{"B/1min", "C/1min", "A/1min"}; !slices.Equal(order, want) {
		t.Fatalf("fetch order %v, want %v", order, want)
	}
}

func TestEvalSymbolKeepsCandlesWithoutRules(t *testing.T) {
	path := filepath.Join(t.TempDir(), "e.db")
	db, e, repo := open(t, path)
	defer func() { _ = db.Close() }()
	defer e.Stop()
	var ticks []Tick
	for i := range 4 {
		ticks = append(ticks, tick("EVAL:A", float64(10+i), i*60))
	}
	if err := e.Ingest(ticks, true); err != nil {
		t.Fatal(err)
	}
	var last int64
	if err := db.R.QueryRow(`SELECT last_ts FROM symbol_state WHERE symbol='EVAL:A'`).Scan(&last); err != nil {
		t.Fatal("last tick time must be committed with the ticks:", err)
	}
	if want := ticks[3].TS.UnixNano(); last != want {
		t.Fatalf("symbol_state last_ts %d, want %d", last, want)
	}
	r := mustRule(t, repo, "r1", `{"symbols":["EVAL:A"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":3}},"op":"gt","right":{"value":10.5}}}`)
	e.AddRule("u1", r, nil)
	e.Sync()
	if err := e.Ingest([]Tick{tick("EVAL:A", 1, 4*60)}, true); err != nil {
		t.Fatal(err)
	}
	if got := len(alertsOf(t, db)); got != 1 {
		t.Fatalf("sma(3) over candles closed before the rule existed is 12 > 10.5: want 1 alert, got %d", got)
	}
}

func TestIngestAfterStopReturnsError(t *testing.T) {
	db, e, _ := open(t, filepath.Join(t.TempDir(), "e.db"))
	defer func() { _ = db.Close() }()
	e.Stop()
	if err := e.Ingest([]Tick{tick("EVAL:A", 1, 0)}, true); !errors.Is(err, ErrStopped) {
		t.Fatalf("Ingest after Stop: %v, want ErrStopped", err)
	}
	e.Sync()
}

func TestStaleStoredRuleIsSkippedOnLoad(t *testing.T) {
	db, e, repo := open(t, filepath.Join(t.TempDir(), "e.db"))
	defer func() { _ = db.Close() }()
	defer e.Stop()
	good := mustRule(t, repo, "good", `{"symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)
	stale := *good
	stale.ID = "stale"
	stale.Condition = []byte(`{"left":{"indicator":{"name":"sma","interval":"1day","outputsize":5}},"op":"gt","right":{"value":1}}`)
	if err := repo.Insert(context.Background(), "u1", &stale); err != nil {
		t.Fatal(err)
	}
	all, err := repo.All(context.Background())
	if err != nil {
		t.Fatal("one stale row must not fail the whole load:", err)
	}
	if len(all) != 1 || all[0].Rule.ID != "good" {
		t.Fatalf("loaded %d rules, want only the valid one", len(all))
	}
	ids, err := repo.IDs(context.Background())
	if err != nil || !ids["stale"] || !ids["good"] {
		t.Fatalf("IDs: %v, %v; a stale rule keeps its state until deleted", ids, err)
	}
	list, err := repo.ListByUser(context.Background(), "u1")
	if err != nil || len(list) != 1 {
		t.Fatalf("ListByUser: %d rules, err %v", len(list), err)
	}
	rt := &countingRuntime{}
	if err := rule.NewService(repo, rt).Delete(context.Background(), "u1", "stale"); err != nil {
		t.Fatal("a stale rule must still be deletable:", err)
	}
	if rt.removed != 0 {
		t.Fatal("a stale rule was never in the runtime; it must not be released")
	}
	if _, err := repo.Get(context.Background(), "u1", "stale"); !errors.Is(err, rule.ErrNotFound) {
		t.Fatalf("after delete: %v", err)
	}
}

type countingRuntime struct{ removed int }

func (c *countingRuntime) RuleAdded(string, *rule.Rule) {}
func (c *countingRuntime) RuleRemoved(*rule.Rule)       { c.removed++ }

func TestSymbolMatchIgnoresCaseButAlertKeepsSpelling(t *testing.T) {
	db, e, repo := open(t, filepath.Join(t.TempDir(), "e.db"))
	defer func() { _ = db.Close() }()
	defer e.Stop()
	e.AddRule("u1", mustRule(t, repo, "r1", `{"symbols":["eur/usd","SUPERf/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`), nil)
	e.Sync()
	if err := e.Ingest([]Tick{tick(rule.SymbolKey("EUR/USD"), 2, 0), tick(rule.SymbolKey("SUPERf/USD"), 2, 0)}, true); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, a := range alertsOf(t, db) {
		got[a.Symbol] = true
	}
	if !got["eur/usd"] || !got["SUPERf/USD"] || len(got) != 2 {
		t.Fatalf("alerts for %v, want eur/usd and SUPERf/USD as the rule spells them", got)
	}
}

func TestOlderMinuteFeedEventCorrectsClosedCandle(t *testing.T) {
	db, e, repo := open(t, filepath.Join(t.TempDir(), "e.db"))
	defer func() { _ = db.Close() }()
	defer e.Stop()
	e.AddRule("u1", mustRule(t, repo, "ind", `{"symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":1}},"op":"gt","right":{"value":4}}}`), nil)
	e.AddRule("u1", mustRule(t, repo, "px", `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":4}}}`), nil)
	e.Sync()
	feed := func(sec int, p float64) {
		tk := tick("BTC/USD", p, sec)
		tk.Recv = time.Now()
		if err := e.Ingest([]Tick{tk}, true); err != nil {
			t.Fatal(err)
		}
	}
	feed(0, 1)  // minute 0
	feed(60, 2) // minute 1 closes minute 0 at 1: sma 1
	feed(0, 5)  // late event for minute 0: its close becomes 5, but it is not a price
	if n := len(alertsOf(t, db)); n != 0 {
		t.Fatalf("a correction must not evaluate rules: %d alerts", n)
	}
	feed(60, 2) // next event: sma over the corrected close is 5 > 4
	got := map[string]int{}
	for _, a := range alertsOf(t, db) {
		got[a.RuleID]++
	}
	if got["ind"] != 1 || got["px"] != 0 {
		t.Fatalf("alerts %v: want the indicator rule only, from the corrected close", got)
	}
}
