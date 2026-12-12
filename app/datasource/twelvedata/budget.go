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

const budgetWindow = time.Minute

// Budget is the one credit budget of the process. It grants at most limit requests in any
// 60 s window, which also bounds every wall-clock minute the API counts whatever the clock
// offset; background requests get at most limit-reserve of them. After a 429 it holds every
// caller until the next minute.
type Budget struct {
	limit, bgLimit int
	now            func() time.Time
	sleep          func(ctx context.Context, d time.Duration) error

	mu      sync.Mutex
	grants  []time.Time // ring of the latest grant times, oldest at head
	head, n int
	blocked time.Time
	stats   BudgetStats
}

type BudgetStats struct {
	LastMinute  int
	Limit       int
	Interactive uint64
	Background  uint64
	RateLimited uint64
}

func NewBudget(limit, reserve int) *Budget {
	return &Budget{
		limit: limit, bgLimit: max(1, limit-reserve), now: time.Now, sleep: sleepCtx,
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
	allowed := b.limit
	if p == Background {
		allowed = b.bgLimit
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b.mu.Lock()
		now := b.now()
		b.expire(now)
		var wait time.Duration
		switch {
		case now.Before(b.blocked):
			wait = b.blocked.Sub(now)
		case b.n >= allowed:
			wait = b.at(b.n - allowed).Add(budgetWindow).Sub(now)
		default:
			b.push(now)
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
	b.expire(b.now())
	s := b.stats
	s.LastMinute, s.Limit = b.n, b.limit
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

// Background returns a view of the budget whose requests always use the
// background share, for work no user is waiting on (indicator warm-up).
func (b *Budget) Background() Exhauster { return backgroundBudget{b} }

type backgroundBudget struct{ b *Budget }

func (v backgroundBudget) Wait(ctx context.Context) error {
	return v.b.Wait(WithPriority(ctx, Background))
}

func (v backgroundBudget) Exhausted() { v.b.Exhausted() }
