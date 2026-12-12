package twelvedata

import (
	"context"
	"sync"
	"time"
)

// Priority orders requests competing for the shared credit budget.
type Priority uint8

const (
	// Interactive work answers a user: backtests, rule creation. It is the default.
	Interactive Priority = iota
	// Background work is periodic refresh; it never takes the credits reserved for interactive work.
	Background
)

type priorityKey struct{}

// WithPriority marks the requests made with ctx.
func WithPriority(ctx context.Context, p Priority) context.Context {
	return context.WithValue(ctx, priorityKey{}, p)
}

func priorityOf(ctx context.Context) Priority {
	p, _ := ctx.Value(priorityKey{}).(Priority)
	return p
}

// Exhauster is a Limiter that learns from the API that the minute's credits are used up.
type Exhauster interface {
	Limiter
	Exhausted()
}

// Observer is a Limiter that learns from each answer's credit headers what a
// request cost and how many credits the key has left this minute.
type Observer interface {
	Limiter
	// Observe reports a request sent at sent; left < 0 when unknown.
	Observe(sent time.Time, cost, left int)
}

const budgetWindow = time.Minute

// Budget is the one credit budget of the process. It grants at most limit credits in any
// 60 s window, which also bounds every wall-clock minute the API counts whatever the clock
// offset; background requests get at most limit-reserve of them and wait while an
// interactive request is waiting. The API's own count (Api-Credits-Left) also holds
// callers back, so other users of the same key are accounted for. After a 429 it holds
// every caller until the next minute.
type Budget struct {
	limit, reserve int
	now            func() time.Time
	sleep          func(ctx context.Context, d time.Duration) error

	mu      sync.Mutex
	grants  []time.Time // ring of the latest grant times, oldest at head
	head, n int
	blocked time.Time
	// apiMin is the wall-clock minute of apiLeft, the credits the API last
	// reported left in it minus the grants since.
	apiMin       time.Time
	apiLeft      int
	waitingInter int
	stats        BudgetStats
}

type BudgetStats struct {
	LastMinute  int
	Limit       int
	Interactive uint64
	Background  uint64
	RateLimited uint64
	// APILeft is what the API last reported left in the current minute, -1 when unknown.
	APILeft int
}

func NewBudget(limit, reserve int) *Budget {
	return &Budget{
		limit: limit, reserve: min(reserve, limit-1), now: time.Now, sleep: sleepCtx,
		grants: make([]time.Time, limit),
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Wait takes one credit, blocking until the window has room for the priority of ctx.
func (b *Budget) Wait(ctx context.Context) error {
	p := priorityOf(ctx)
	allowed, floor := b.limit, 0
	if p == Background {
		allowed, floor = b.limit-b.reserve, b.reserve
	} else {
		b.mu.Lock()
		b.waitingInter++
		b.mu.Unlock()
		defer func() {
			b.mu.Lock()
			b.waitingInter--
			b.mu.Unlock()
		}()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b.mu.Lock()
		now := b.now()
		b.expire(now)
		minute := now.Truncate(time.Minute)
		var wait time.Duration
		switch {
		case now.Before(b.blocked):
			wait = b.blocked.Sub(now)
		case b.n >= allowed:
			wait = b.at(b.n - allowed).Add(budgetWindow).Sub(now)
		case minute.Equal(b.apiMin) && b.apiLeft <= floor:
			wait = minute.Add(time.Minute + time.Second).Sub(now)
		case p == Background && b.waitingInter > 0:
			wait = 5 * time.Millisecond
		default:
			b.push(now)
			if minute.Equal(b.apiMin) {
				b.apiLeft--
			}
			if p == Background {
				b.stats.Background++
			} else {
				b.stats.Interactive++
			}
			b.mu.Unlock()
			return nil
		}
		b.mu.Unlock()
		if err := b.sleep(ctx, max(wait, time.Millisecond)); err != nil {
			return err
		}
	}
}

// Observe charges what a request cost beyond the one credit Wait took, and
// adopts the API's count of credits left in the minute the request was sent.
// A request sent within a second of a minute boundary may have been counted
// in either minute, so its count is ignored.
func (b *Budget) Observe(sent time.Time, cost, left int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for range cost - 1 {
		if b.n == len(b.grants) {
			break
		}
		b.push(b.now())
	}
	minute := sent.Truncate(time.Minute)
	if left < 0 || sent.Sub(minute) < time.Second || sent.Sub(minute) > 59*time.Second {
		return
	}
	switch {
	case minute.Equal(b.apiMin):
		b.apiLeft = min(b.apiLeft, left)
	case minute.After(b.apiMin):
		b.apiMin, b.apiLeft = minute, left
	}
}

// Exhausted blocks every caller until the next wall-clock minute (plus a second for clock offset).
func (b *Budget) Exhausted() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stats.RateLimited++
	if until := b.now().Truncate(time.Minute).Add(time.Minute + time.Second); until.After(b.blocked) {
		b.blocked = until
	}
}

func (b *Budget) Stats() BudgetStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	b.expire(now)
	s := b.stats
	s.LastMinute, s.Limit, s.APILeft = b.n, b.limit, -1
	if now.Truncate(time.Minute).Equal(b.apiMin) {
		s.APILeft = b.apiLeft
	}
	return s
}

func (b *Budget) expire(now time.Time) {
	for b.n > 0 && !b.grants[b.head].Add(budgetWindow).After(now) {
		b.head = (b.head + 1) % len(b.grants)
		b.n--
	}
}

func (b *Budget) at(i int) time.Time { return b.grants[(b.head+i)%len(b.grants)] }

func (b *Budget) push(t time.Time) {
	b.grants[(b.head+b.n)%len(b.grants)] = t
	b.n++
}
