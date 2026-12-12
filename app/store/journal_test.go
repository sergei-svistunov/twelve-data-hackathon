package store

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"events/app/alert"
	"events/app/market"
	"events/app/platform/sqlite"
	"events/app/rule"
)

func openJ(t testing.TB, dir string, seg int64) *Journal {
	t.Helper()
	s, err := OpenJournal(JournalOptions{Dir: dir, SegmentSize: seg, OnFail: func(err error) { t.Errorf("journal failed: %v", err) }})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func sortedState(st *State) *State {
	sort.Slice(st.RuleStates, func(i, j int) bool {
		return st.RuleStates[i].RuleID+st.RuleStates[i].Symbol < st.RuleStates[j].RuleID+st.RuleStates[j].Symbol
	})
	sort.Slice(st.Symbols, func(i, j int) bool { return st.Symbols[i].Symbol < st.Symbols[j].Symbol })
	sort.Slice(st.Daily, func(i, j int) bool { return st.Daily[i].RuleID < st.Daily[j].RuleID })
	sort.Slice(st.News, func(i, j int) bool { return st.News[i].RuleID < st.News[j].RuleID })
	return st
}

func TestJournalStoreSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := openJ(t, dir, 256) // tiny segments: the state spans many
	t0 := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	for i := range 30 {
		b := &Batch{
			Alerts: []alert.Alert{{ID: fmt.Sprintf("a_%02d", i), UserID: "u", RuleID: "r_1", Symbol: "EVAL:X",
				TriggeredAt: t0.Add(time.Duration(i) * time.Second), DetectedAt: t0.Add(time.Duration(30-i%3) * time.Second),
				Values: map[string]any{"price": float64(i)}}},
			RuleStates: []RuleState{{RuleID: "r_1", Symbol: "EVAL:X", State: rule.State{Fired: i%2 == 0, Prev: []uint8{uint8(i % 4)}}}},
			Symbols:    []SymbolTS{{Symbol: "EVAL:X", LastTS: int64(i)}},
			Candles:    []CandleRow{{Symbol: "EVAL:X", Interval: "1min", C: market.Candle{TS: int64(i/2) * 60, Close: float64(i)}}},
		}
		if i == 20 {
			b.Prunes = []Prune{{Symbol: "EVAL:X", Interval: "1min", Before: 3 * 60}}
		}
		if err := s.Commit(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Commit(ctx, &Batch{
		Daily: []DailyState{{RuleID: "r_d", Symbol: "AAPL", LastDate: "2026-12-11"}, {RuleID: "r_gone", Symbol: "AAPL", LastDate: "x"}},
		News:  []NewsState{{RuleID: "r_n", Symbol: "MSFT", Seen: []string{"1", "2"}}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(ctx, &Batch{DeleteRules: []string{"r_gone"}}); err != nil {
		t.Fatal(err)
	}
	if _, segs := s.Stats(); segs < 3 {
		t.Fatalf("%d segments", segs)
	}

	before, _ := s.Load(ctx)
	alerts, _ := s.AlertsSince(ctx, "u", t0.Add(29*time.Second))
	candles, _ := s.Candles(ctx, "EVAL:X", "1min", 5)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = openJ(t, dir, 256)
	defer func() { _ = s.Close() }()
	after, _ := s.Load(ctx)
	if !reflect.DeepEqual(sortedState(before), sortedState(after)) {
		t.Fatalf("state after reopen\n%+v\nwant\n%+v", after, before)
	}
	if len(after.Daily) != 1 || after.Daily[0].RuleID != "r_d" {
		t.Fatalf("daily %+v: the deleted rule's state must be gone", after.Daily)
	}
	again, _ := s.AlertsSince(ctx, "u", t0.Add(29*time.Second))
	if !reflect.DeepEqual(alerts, again) || len(again) != 20 {
		t.Fatalf("alerts after reopen: %d, %v", len(again), again)
	}
	for i := 1; i < len(again); i++ {
		if again[i].DetectedAt.Before(again[i-1].DetectedAt) {
			t.Fatal("alerts must be ordered by detected_at")
		}
	}
	if string(again[0].Stored) != `{"price":1}` || string(again[1].Stored) != `{"price":4}` {
		t.Fatalf("first alert %+v: ties keep commit order", again[0])
	}
	got, _ := s.Candles(ctx, "EVAL:X", "1min", 5)
	if !reflect.DeepEqual(candles, got) || len(got) != 5 || got[4].TS != 14*60 || got[4].Close != 29 {
		t.Fatalf("candles %+v, want the newest 5 with the last upsert", got)
	}
	all, _ := s.Candles(ctx, "EVAL:X", "1min", 1000)
	if all[0].TS != 4*60 {
		t.Fatalf("oldest candle %d: the prune must hold after replay", all[0].TS)
	}
	if none, _ := s.AlertsSince(ctx, "other", t0); len(none) != 0 {
		t.Fatal("alerts of another user")
	}
}

func TestJournalStoreGroupCommit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s := openJ(t, dir, 4096)
	var wg sync.WaitGroup
	for w := range 16 {
		wg.Go(func() {
			for i := range 50 {
				a := alert.Alert{ID: fmt.Sprintf("a_%d_%d", w, i), UserID: "u", RuleID: "r", Symbol: "S", DetectedAt: time.Unix(int64(i), 0)}
				if err := s.Commit(ctx, &Batch{Alerts: []alert.Alert{a}}); err != nil {
					t.Error(err)
				}
				// Visible as soon as Commit returns.
				if got, _ := s.AlertsSince(ctx, "u", a.DetectedAt); !containsID(got, a.ID) {
					t.Errorf("%s not visible after Commit", a.ID)
				}
			}
		})
	}
	wg.Wait()
	_ = s.Close()
	s = openJ(t, dir, 4096)
	defer func() { _ = s.Close() }()
	if got, _ := s.AlertsSince(ctx, "u", time.Unix(0, 0)); len(got) != 800 {
		t.Fatalf("%d alerts after reopen, want 800", len(got))
	}
}

func containsID(as []alert.Alert, id string) bool {
	for _, a := range as {
		if a.ID == id {
			return true
		}
	}
	return false
}

func TestJournalStoreRefusesSecondProcess(t *testing.T) {
	dir := t.TempDir()
	s := openJ(t, dir, 0)
	defer func() { _ = s.Close() }()
	if _, err := OpenJournal(JournalOptions{Dir: dir}); err == nil {
		t.Fatal("a second store on the same directory must fail")
	}
}

func BenchmarkJournalCommit(b *testing.B) {
	s := openJ(b, b.TempDir(), 0)
	defer func() { _ = s.Close() }()
	ctx := context.Background()
	batch := sampleBatch()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := s.Commit(ctx, batch); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestJournalConformance(t *testing.T) {
	testConformance(t, func(t *testing.T, dir string) Store {
		s := openJ(t, dir, 256)
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}

func TestSwitchingStoresIsOneWay(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := sqlite.Open(filepath.Join(dir, "e.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	opts := JournalOptions{Dir: filepath.Join(dir, "journal")}

	sq, err := Open(ctx, KindSQLite, db, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := sq.Commit(ctx, &Batch{Alerts: []alert.Alert{mkAlert("a", "u", 1)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, KindJournal, db, opts); err == nil {
		t.Fatal("journal over a database with alerts must be refused")
	}
	if _, err := db.W.ExecContext(ctx, `DELETE FROM alerts`); err != nil {
		t.Fatal(err)
	}
	j, err := Open(ctx, KindJournal, db, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Commit(ctx, &Batch{Alerts: []alert.Alert{mkAlert("b", "u", 1)}}); err != nil {
		t.Fatal(err)
	}
	_ = j.Close()
	if _, err := Open(ctx, KindSQLite, db, opts); err == nil {
		t.Fatal("sqlite next to a journal with records must be refused")
	}
	if _, err := Open(ctx, "mysql", db, opts); err == nil {
		t.Fatal("unknown kind")
	}
}

func TestJournalDeleteRuleDropsOnlyItsState(t *testing.T) {
	ctx := context.Background()
	st, err := OpenJournal(JournalOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	b := &Batch{
		RuleStates: []RuleState{{RuleID: "r1", Symbol: "A", State: rule.State{Fired: true}}, {RuleID: "r1", Symbol: "B"}, {RuleID: "r2", Symbol: "A"}},
		Daily:      []DailyState{{RuleID: "r1", Symbol: "A", LastDate: "2026-12-11"}, {RuleID: "r2", Symbol: "A", LastDate: "2026-12-11"}},
		News:       []NewsState{{RuleID: "r1", Symbol: "A", Seen: []string{"n1"}}},
	}
	if err := st.Commit(ctx, b); err != nil {
		t.Fatal(err)
	}
	if err := st.Commit(ctx, &Batch{DeleteRules: []string{"r1"}}); err != nil {
		t.Fatal(err)
	}
	got, err := st.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.RuleStates) != 1 || got.RuleStates[0].RuleID != "r2" || len(got.Daily) != 1 || got.Daily[0].RuleID != "r2" || len(got.News) != 0 {
		t.Fatalf("after deleting r1: %+v", got)
	}
}

// An error from Commit must mean the batch was not committed, whatever the
// context did, or a caller that retries would write it twice.
func TestJournalCommitErrorMeansNotWritten(t *testing.T) {
	ctx := context.Background()
	st, err := OpenJournal(JournalOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	ok := 0
	for i := range 200 {
		a := alert.Alert{ID: fmt.Sprintf("a%d", i), UserID: "u1", RuleID: "r1", Symbol: "EVAL:A", TriggeredAt: time.Unix(1, 0), DetectedAt: time.Unix(int64(i+1), 0), Stored: []byte(`{"price":1}`)}
		if st.Commit(canceled, &Batch{Alerts: []alert.Alert{a}}) == nil {
			ok++
		}
	}
	got, err := st.AlertsSince(ctx, "u1", time.Unix(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != ok {
		t.Fatalf("%d commits reported success, %d alerts stored", ok, len(got))
	}
}
