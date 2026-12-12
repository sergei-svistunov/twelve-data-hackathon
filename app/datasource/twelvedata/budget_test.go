package twelvedata

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"
)

// fakeClock advances only when a caller sleeps, so tests see exactly how long the budget made them wait.
type fakeClock struct {
	mu    sync.Mutex
	t     time.Time
	slept time.Duration
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) sleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	c.slept += d
	return ctx.Err()
}

func (c *fakeClock) waited() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	w := c.slept
	c.slept = 0
	return w
}

func newTestBudget(limit, reserve int, start time.Time) (*Budget, *fakeClock) {
	clk := &fakeClock{t: start}
	b := NewBudget(limit, reserve)
	b.now, b.sleep = clk.now, clk.sleep
	return b, clk
}

var t0 = time.Date(2026, 12, 12, 10, 0, 20, 0, time.UTC)

func TestBudgetCapsEverySixtySecondWindow(t *testing.T) {
	b, clk := newTestBudget(10, 3, t0)
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		if err := b.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if w := clk.waited(); w != 0 {
		t.Fatalf("first 10 credits waited %v", w)
	}
	if s := b.Stats(); s.LastMinute != 10 || s.Interactive != 10 {
		t.Fatalf("stats %+v", s)
	}
	if err := b.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if w := clk.waited(); w != time.Minute {
		t.Fatalf("11th credit waited %v, want 1m (until the first grant leaves the window)", w)
	}
}

func TestBudgetReservesCreditsForInteractiveWork(t *testing.T) {
	b, clk := newTestBudget(10, 3, t0)
	bg := WithPriority(context.Background(), Background)
	for i := 0; i < 7; i++ {
		if err := b.Wait(bg); err != nil {
			t.Fatal(err)
		}
	}
	if w := clk.waited(); w != 0 {
		t.Fatalf("background within its share waited %v", w)
	}
	for i := 0; i < 3; i++ {
		if err := b.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if w := clk.waited(); w != 0 {
		t.Fatalf("interactive work was starved by background refresh: waited %v", w)
	}
	clk.t = t0.Add(30 * time.Second)
	if err := b.Wait(bg); err != nil {
		t.Fatal(err)
	}
	if w := clk.waited(); w != 30*time.Second {
		t.Fatalf("background beyond its share waited %v, want 30s", w)
	}
	if s := b.Stats(); s.Background != 8 || s.Interactive != 3 {
		t.Fatalf("stats %+v", s)
	}
}

func TestBudgetWaitsForTheNextMinuteAfterExhausted(t *testing.T) {
	b, clk := newTestBudget(590, 140, t0)
	b.Exhausted()
	if err := b.Wait(WithPriority(context.Background(), Background)); err != nil {
		t.Fatal(err)
	}
	if got, want := clk.now(), time.Date(2026, 12, 12, 10, 1, 1, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("after a 429 at %s the next request went out at %s, want %s", t0.Format(time.TimeOnly), got.Format(time.TimeOnly), want.Format(time.TimeOnly))
	}
	if s := b.Stats(); s.RateLimited != 1 {
		t.Fatalf("stats %+v", s)
	}
}

func TestBudgetWaitHonorsCancel(t *testing.T) {
	b := NewBudget(1, 0)
	ctx, cancel := context.WithCancel(context.Background())
	if err := b.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := b.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

func TestClientRetriesOnceAfter429WithBudget(t *testing.T) {
	var limited int
	c, _, hits := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if limited > 0 {
			limited--
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}`))
			return
		}
		_, _ = w.Write([]byte(`{"values":[{"datetime":"2026-12-11","close":"1"}],"status":"ok"}`))
	})
	b, clk := newTestBudget(590, 140, t0)
	c.limiter = b
	ctx := context.Background()

	limited = 1
	if _, err := c.TimeSeries(ctx, "AAPL", "1day", 5); err != nil {
		t.Fatalf("one 429 then success: %v", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("hits = %d, want 2 (one retry)", hits.Load())
	}
	if w := clk.waited(); w != 41*time.Second {
		t.Fatalf("retry waited %v, want 41s (until 10:01:01)", w)
	}

	limited = 2
	if _, err := c.TimeSeries(ctx, "MSFT", "1day", 5); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("two 429s: err = %v, want ErrRateLimited", err)
	}
	if hits.Load() != 4 {
		t.Fatalf("hits = %d, want 4: the retry happens once, not in a loop", hits.Load())
	}
}

func TestBackgroundShareAndInteractivePrecedence(t *testing.T) {
	b := NewBudget(3, 2)
	bg := WithPriority(context.Background(), Background)
	if err := b.Wait(bg); err != nil {
		t.Fatal(err)
	}
	if s := b.Stats(); s.Background != 1 || s.Interactive != 0 {
		t.Fatalf("stats %+v", s)
	}
	ctx, cancel := context.WithTimeout(bg, 20*time.Millisecond)
	defer cancel()
	if err := b.Wait(ctx); err == nil {
		t.Fatal("background share is 1 of 3 with 2 reserved; the second background request must wait")
	}
	if err := b.Wait(context.Background()); err != nil {
		t.Fatal("interactive work still has its reserve:", err)
	}

	b = NewBudget(10, 0)
	b.mu.Lock()
	b.waitingInter = 1 // an interactive request is queued
	b.mu.Unlock()
	ctx, cancel = context.WithTimeout(bg, 20*time.Millisecond)
	defer cancel()
	if err := b.Wait(ctx); err == nil {
		t.Fatal("background must not take a credit while interactive work waits")
	}
}

func TestObserveChargesCostAndFollowsAPICount(t *testing.T) {
	b, clk := newTestBudget(100, 10, t0)
	ctx := context.Background()

	if err := b.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	b.Observe(clk.now(), 5, -1)
	if s := b.Stats(); s.LastMinute != 5 || s.APILeft != -1 {
		t.Fatalf("a 5-credit request: %+v, want 5 credits counted", s)
	}

	// Another user of the key left 11 credits this minute: background keeps
	// the reserve of 10, so it gets one more; interactive work gets the rest.
	b.Observe(clk.now(), 1, 11)
	bg := WithPriority(ctx, Background)
	if err := b.Wait(bg); err != nil {
		t.Fatal(err)
	}
	if err := b.Wait(bg); err != nil {
		t.Fatal(err)
	}
	if w := clk.waited(); w != 41*time.Second {
		t.Fatalf("second background request waited %v, want 41s (next minute + 1 s)", w)
	}

	// A count from the first second of a minute may belong to the previous one.
	b.Observe(time.Date(2026, 12, 12, 10, 1, 0, 500e6, time.UTC), 1, 0)
	if s := b.Stats(); s.APILeft == 0 {
		t.Fatalf("a count read at a minute boundary must be ignored: %+v", s)
	}
}
