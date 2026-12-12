package market

import (
	"context"
	"sync"
	"time"
)

// TokenBucket is a token bucket: perMinute tokens per minute, at most burst saved up.
type TokenBucket struct {
	mu     sync.Mutex
	tokens float64
	burst  float64
	rate   float64 // tokens per second
	last   time.Time
}

func NewTokenBucket(perMinute, burst int) *TokenBucket {
	return &TokenBucket{tokens: float64(burst), burst: float64(burst), rate: float64(perMinute) / 60, last: time.Now()}
}

func (b *TokenBucket) Wait(ctx context.Context) error {
	for {
		b.mu.Lock()
		now := time.Now()
		b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
		b.last = now
		if b.tokens >= 1 {
			b.tokens--
			b.mu.Unlock()
			return nil
		}
		wait := time.Duration((1 - b.tokens) / b.rate * float64(time.Second))
		b.mu.Unlock()
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		}
	}
}
