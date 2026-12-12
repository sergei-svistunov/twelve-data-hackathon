package engine

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"events/app/alert"
	"events/app/platform/sqlite"
	"events/app/rule"
	"events/app/store"
)

func open(t *testing.T, path string) (*sqlite.DB, *Engine, *rule.Repository) {
	t.Helper()
	db, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	e := New(store.NewSQLite(db), slog.New(slog.NewTextHandler(io.Discard, nil)), 4)
	e.Start()
	return db, e, rule.NewRepository(db)
}

func mustRule(t *testing.T, repo *rule.Repository, id, body string) *rule.Rule {
	t.Helper()
	r, err := rule.Parse([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	r.ID, r.CreatedAt = id, time.Now()
	if err := repo.Insert(context.Background(), "u1", r); err != nil {
		t.Fatal(err)
	}
	return r
}

func tick(sym string, p float64, sec int) Tick {
	return Tick{Symbol: sym, Price: p, TS: time.Unix(1_800_000_000+int64(sec), 0).UTC()}
}

func TestFiresOnceAndSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "e.db")
	db, e, repo := open(t, path)
	r := mustRule(t, repo, "r1", `{"symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}}`)
	e.AddRule("u1", r, nil)
	e.Sync()
	ticks := []Tick{tick("EVAL:A", 9, 0), tick("EVAL:A", 11, 1), tick("EVAL:A", 12, 2)}
	if err := e.Ingest(ticks, true); err != nil {
		t.Fatal(err)
	}
	alerts := alertsOf(t, db)
	if len(alerts) != 1 || !alerts[0].TriggeredAt.Equal(ticks[1].TS) {
		t.Fatalf("alerts: %+v", alerts)
	}
	e.Stop()
	_ = db.Close()

	db, e, repo = open(t, path)
	defer func() { _ = db.Close() }()
	defer e.Stop()
	if err := load(e, db, repo); err != nil {
		t.Fatal(err)
	}
	if err := e.Ingest([]Tick{tick("EVAL:A", 13, 3), tick("EVAL:A", 9, 4), tick("EVAL:A", 10.5, 5)}, true); err != nil {
		t.Fatal(err)
	}
	if got := len(alertsOf(t, db)); got != 2 {
		t.Fatalf("want 2 alerts after the second crossing, got %d", got)
	}
}

func TestAlwaysTrueFiresOnce(t *testing.T) {
	db, e, repo := open(t, filepath.Join(t.TempDir(), "e.db"))
	defer func() { _ = db.Close() }()
	defer e.Stop()
	r := mustRule(t, repo, "r1", `{"symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`)
	e.AddRule("u1", r, nil)
	e.Sync()
	for i := 0; i < 5; i++ {
		if err := e.Ingest([]Tick{tick("EVAL:A", 1, i)}, true); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(alertsOf(t, db)); got != 1 {
		t.Fatalf("got %d alerts", got)
	}
}

// load restores the stored rules and their state the way serve does.
func load(e *Engine, db *sqlite.DB, repo *rule.Repository) error {
	all, err := repo.All(context.Background())
	if err != nil {
		return err
	}
	st, err := store.NewSQLite(db).Load(context.Background())
	if err != nil {
		return err
	}
	e.Load(all, st.RuleStates)
	return nil
}

func alertsOf(t *testing.T, db *sqlite.DB) []alert.Alert {
	t.Helper()
	a, err := store.NewSQLite(db).AlertsSince(context.Background(), "u1", time.Unix(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	return a
}
