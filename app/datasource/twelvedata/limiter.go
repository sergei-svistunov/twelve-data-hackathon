package twelvedata

import (
	"context"
	"sync"
	"time"
)

// Limiter is called before every request, which costs one credit; a credit
// scheduler for the shared per-minute budget plugs in here.
type Limiter interface {
	Wait(ctx context.Context) error
}

// TokenBucket lets burst requests through at once and then one every minute/perMinute.
type TokenBucket struct {
	mu       sync.Mutex
	interval time.Duration
	window   time.Duration
	tat      time.Time
}

func NewTokenBucket(perMinute, burst int) *TokenBucket {
	interval := time.Minute / time.Duration(perMinute)
	return &TokenBucket{interval: interval, window: time.Duration(burst-1) * interval}
}

func (b *TokenBucket) Wait(ctx context.Context) error {
	b.mu.Lock()
	now := time.Now()
	if b.tat.Before(now) {
		b.tat = now
	}
	wait := b.tat.Add(-b.window).Sub(now)
	b.tat = b.tat.Add(b.interval)
	b.mu.Unlock()
	if wait <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
