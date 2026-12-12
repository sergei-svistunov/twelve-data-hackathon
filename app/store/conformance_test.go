package store

import (
	"context"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"events/app/alert"
	"events/app/market"
	"events/app/platform/sqlite"
	"events/app/rule"
)

// opener opens the store kept in dir; reopening the same dir must see every committed batch.
type opener func(t *testing.T, dir string) Store

func TestSQLiteConformance(t *testing.T) {
	testConformance(t, func(t *testing.T, dir string) Store {
		db, err := sqlite.Open(filepath.Join(dir, "s.db"))
		if err != nil {
			t.Fatal(err)
		}
		st := NewSQLite(db)
		t.Cleanup(func() { _ = db.Close() })
		return st
	})
}

func at(sec int) time.Time { return time.Unix(1_800_000_000+int64(sec), 0).UTC() }

func mkAlert(id, user string, det int) alert.Alert {
	return alert.Alert{ID: id, UserID: user, RuleID: "r1", Symbol: "EVAL:A", TriggeredAt: at(det - 1), DetectedAt: at(det),
		Values: map[string]any{"price": 10.5}}
}

func testConformance(t *testing.T, open opener) {
	ctx := context.Background()
	dir := t.TempDir()
	st := open(t, dir)

	prev := []uint8{1, 2}
	b := &Batch{
		Alerts: []alert.Alert{mkAlert("a2", "u1", 5), mkAlert("a1", "u1", 3), mkAlert("b1", "u2", 4)},
		RuleStates: []RuleState{
			{RuleID: "r1", Symbol: "EVAL:A", State: rule.State{Fired: true, Prev: prev}},
			{RuleID: "r2", Symbol: "EVAL:A", State: rule.State{Prev: []uint8{0}}},
		},
		Symbols: []SymbolTS{{Symbol: "EVAL:A", LastTS: 42}},
		Daily:   []DailyState{{RuleID: "d1", Symbol: "AAPL", LastDate: "2026-12-11"}},
		News:    []NewsState{{RuleID: "n1", Symbol: "AAPL", Seen: []string{"x", "y"}}},
	}
	for i := range 5 {
		b.Candles = append(b.Candles, CandleRow{Symbol: "EVAL:A", Interval: "1min", C: market.Candle{TS: int64(60 * i), Open: 1, High: 2, Low: 0.5, Close: float64(i)}})
	}
	if err := st.Commit(ctx, b); err != nil {
		t.Fatal(err)
	}
	prev[0] = 9 // the store must have copied the batch

	// A later commit with the same detection time sorts after the earlier one.
	if err := st.Commit(ctx, &Batch{
		Alerts:     []alert.Alert{mkAlert("a3", "u1", 5)},
		RuleStates: []RuleState{{RuleID: "r1", Symbol: "EVAL:A", State: rule.State{Prev: []uint8{3, 4}}}},
		Candles:    []CandleRow{{Symbol: "EVAL:A", Interval: "1min", C: market.Candle{TS: 240, Open: 1, High: 3, Low: 0.5, Close: 7}}},
		Prunes:     []Prune{{Symbol: "EVAL:A", Interval: "1min", Before: 60}},
		Symbols:    []SymbolTS{{Symbol: "EVAL:A", LastTS: 43}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.Commit(ctx, &Batch{}); err != nil {
		t.Fatalf("empty batch: %v", err)
	}

	check := func(st Store) {
		t.Helper()
		got, err := st.AlertsSince(ctx, "u1", at(0))
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, a := range got {
			ids = append(ids, a.ID)
		}
		if !slices.Equal(ids, []string{"a1", "a2", "a3"}) {
			t.Fatalf("alert order: %v", ids)
		}
		a := got[0]
		if a.UserID != "u1" || a.RuleID != "r1" || a.Symbol != "EVAL:A" || !a.TriggeredAt.Equal(at(2)) || !a.DetectedAt.Equal(at(3)) ||
			string(a.Stored) != `{"price":10.5}` {
			t.Fatalf("alert fields: %+v", a)
		}
		if got, _ := st.AlertsSince(ctx, "u1", at(4)); len(got) != 2 {
			t.Fatalf("since filter: %d", len(got))
		}
		if got, _ := st.AlertsSince(ctx, "nobody", at(0)); got == nil || len(got) != 0 {
			t.Fatalf("unknown user: %#v", got)
		}

		cs, err := st.Candles(ctx, "EVAL:A", "1min", 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(cs) != 2 || cs[0].TS != 180 || cs[1].TS != 240 || cs[1].Close != 7 || cs[1].High != 3 {
			t.Fatalf("newest candles: %+v", cs)
		}
		all, _ := st.Candles(ctx, "EVAL:A", "1min", 100)
		if len(all) != 3 || all[0].TS != 120 {
			t.Fatalf("pruned candles: %+v", all)
		}

		s, err := st.Load(ctx)
		if err != nil {
			t.Fatal(err)
		}
		slices.SortFunc(s.RuleStates, func(a, b RuleState) int { return strings.Compare(a.RuleID, b.RuleID) })
		want := []RuleState{
			{RuleID: "r1", Symbol: "EVAL:A", State: rule.State{Prev: []uint8{3, 4}}},
			{RuleID: "r2", Symbol: "EVAL:A", State: rule.State{Prev: []uint8{0}}},
		}
		if !reflect.DeepEqual(s.RuleStates, want) {
			t.Fatalf("rule states: %+v", s.RuleStates)
		}
		if !reflect.DeepEqual(s.Symbols, []SymbolTS{{"EVAL:A", 43}}) ||
			!reflect.DeepEqual(s.Daily, []DailyState{{"d1", "AAPL", "2026-12-11"}}) ||
			!reflect.DeepEqual(s.News, []NewsState{{"n1", "AAPL", []string{"x", "y"}}}) {
			t.Fatalf("state: %+v", s)
		}
	}
	check(st)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st = open(t, dir)
	check(st)

	if err := st.Commit(ctx, &Batch{DeleteRules: []string{"r2", "d1", "n1"}}); err != nil {
		t.Fatal(err)
	}
	s, err := st.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.RuleStates) != 1 || s.RuleStates[0].RuleID != "r1" || len(s.Daily) != 0 || len(s.News) != 0 {
		t.Fatalf("after delete: %+v", s)
	}
	if got := s.Orphans(map[string]bool{"r1": true}); len(got) != 0 {
		t.Fatalf("orphans: %v", got)
	}
	if got := s.Orphans(map[string]bool{}); !slices.Equal(got, []string{"r1"}) {
		t.Fatalf("orphans: %v", got)
	}
}

// A first commit that fails (here: its context is canceled) must not leave the
// store unable to commit.
func TestSQLiteRecoversFromAFailedFirstCommit(t *testing.T) {
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	st := NewSQLite(db)
	defer func() { _ = st.Close() }()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := st.Commit(canceled, &Batch{Alerts: []alert.Alert{mkAlert("a1", "u1", 1)}}); err == nil {
		t.Fatal("a commit with a canceled context succeeded")
	}
	if err := st.Commit(context.Background(), &Batch{Alerts: []alert.Alert{mkAlert("a2", "u1", 2)}}); err != nil {
		t.Fatalf("the next commit: %v", err)
	}
}
