package feed

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"events/app/alert"
	"events/app/engine"
	"events/app/platform/sqlite"
	"events/app/rule"
	"events/app/store"
	tdfeed "events/internal/feed"
)

func TestWorkerStreamsTicksAndCountsRefusedSymbols(t *testing.T) {
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "e.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := engine.New(store.NewSQLite(db), log, 2)
	var mu sync.Mutex
	var got []alert.Alert
	eng.OnAlerts = func(as []alert.Alert) {
		mu.Lock()
		got = append(got, as...)
		mu.Unlock()
	}
	eng.Start()
	defer eng.Stop()
	r, err := rule.Parse([]byte(`{"symbols":["AAA"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`))
	if err != nil {
		t.Fatal(err)
	}
	r.ID = "r1"
	eng.AddRule("u1", r, nil)
	eng.Sync()

	srv := httptest.NewServer(&tdfeed.Sim{Rate: 200, MaxSymbols: 2})
	defer srv.Close()
	w := NewWorker("ws"+strings.TrimPrefix(srv.URL, "http"), eng, log)
	w.Subscribe([]string{"AAA", "BBB", "CCC", "EVAL:X"})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n > 0 && w.Failed() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if f := w.Failed(); f != 1 {
		t.Fatalf("refused symbols: %d, want 1 (the server accepts two)", f)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("alerts: %d, want 1", len(got))
	}
	if lag := got[0].DetectedAt.Sub(got[0].TriggeredAt); lag < 0 || lag > time.Second {
		t.Fatalf("triggered_at %v should be the receive time, just before detected_at %v", got[0].TriggeredAt, got[0].DetectedAt)
	}
}
