package engine

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"events/app/platform/sqlite"
	"events/app/rule"
	"events/app/store"
)

// TestShardsCommitDirectlyToAGroupingStore: with the journal every shard
// commits its own batch; alerts stay exactly-once across a restart.
func TestShardsCommitDirectlyToAGroupingStore(t *testing.T) {
	dir := t.TempDir()
	db, err := sqlite.Open(filepath.Join(dir, "e.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	repo := rule.NewRepository(db)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	openEngine := func() (*store.Journal, *Engine) {
		st, err := store.OpenJournal(store.JournalOptions{Dir: filepath.Join(dir, "journal"), SegmentSize: 4096})
		if err != nil {
			t.Fatal(err)
		}
		e := New(st, log, 4)
		if !e.direct {
			t.Fatal("the journal groups commits: shards must commit directly")
		}
		e.Start()
		return st, e
	}
	ctx := context.Background()
	st, e := openEngine()
	const syms, n = 8, 50
	for i := range syms {
		r := mustRule(t, repo, fmt.Sprintf("r%d", i), fmt.Sprintf(`{"symbols":["EVAL:D%d"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}}`, i))
		e.AddRule("u1", r, nil)
	}
	e.Sync()
	feed := func(e *Engine, sym string, from, to int) {
		for k := from; k < to; k++ {
			p := 9.0
			if k%2 == 1 {
				p = 11
			}
			if err := e.Ingest([]Tick{tick(sym, p, k)}, true); err != nil {
				t.Error(err)
			}
		}
	}
	var wg sync.WaitGroup
	for i := range syms {
		wg.Go(func() { feed(e, fmt.Sprintf("EVAL:D%d", i), 0, n) })
	}
	wg.Wait()
	count := func(st store.Store) int {
		a, err := st.AlertsSince(ctx, "u1", time.Unix(0, 0))
		if err != nil {
			t.Fatal(err)
		}
		return len(a)
	}
	if got := count(st); got != syms*n/2 {
		t.Fatalf("%d alerts, want %d (one per crossing)", got, syms*n/2)
	}
	e.Stop()
	_ = st.Close()

	st, e = openEngine()
	defer func() { _ = st.Close() }()
	defer e.Stop()
	all, err := repo.All(ctx)
	if err != nil {
		t.Fatal(err)
	}
	state, err := st.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	e.Load(all, state.RuleStates)
	for i := range syms {
		feed(e, fmt.Sprintf("EVAL:D%d", i), n+1, n+4) // 11 (still above: no alert), 9, 11
	}
	if got := count(st); got != syms*(n/2+1) {
		t.Fatalf("%d alerts after restart, want %d", got, syms*(n/2+1))
	}
}
