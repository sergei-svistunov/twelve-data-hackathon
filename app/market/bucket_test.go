package market

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestTokenBucketPacesAfterBurst(t *testing.T) {
	b := NewTokenBucket(600, 3) // one token per 100 ms after a burst of 3
	start := time.Now()
	for range 5 {
		if err := b.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d < 180*time.Millisecond || d > time.Second {
		t.Fatalf("5 waits took %v, want about 200ms", d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := b.Wait(ctx); err == nil {
		t.Fatal("an empty bucket must honour a cancelled context")
	}
}

type countingLimiter struct{ n atomic.Int32 }

func (c *countingLimiter) Wait(context.Context) error { c.n.Add(1); return nil }

func TestTDSourceWaitsOnInjectedLimiter(t *testing.T) {
	s, srv := newTestSource(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(seriesJSON)) }, "2026-12-12T15:12:30Z")
	defer srv.Close()
	lim := &countingLimiter{}
	s.Limiter = lim
	for range 2 {
		if _, err := s.Candles(context.Background(), "BTC/USD", "5min", 3); err != nil {
			t.Fatal(err)
		}
	}
	if n := lim.n.Load(); n != 2 {
		t.Fatalf("limiter waits: %d, want one per request", n)
	}
}
