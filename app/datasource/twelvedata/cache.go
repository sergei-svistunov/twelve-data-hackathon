package twelvedata

import (
	"context"
	"errors"
	"sync"
	"time"
)

type entry struct {
	done chan struct{}
	val  any
	err  error
	exp  time.Time
}

// cache keeps successful results for a TTL and lets concurrent identical
// requests share one in-flight call. Errors are never kept.
type cache struct {
	mu sync.Mutex
	m  map[string]*entry
}

const maxCacheEntries = 4096

func (c *cache) do(ctx context.Context, key string, ttl time.Duration, fn func() (any, error)) (any, error) {
	now := time.Now()
	c.mu.Lock()
	if c.m == nil {
		c.m = make(map[string]*entry)
	}
	if e, ok := c.m[key]; ok {
		select {
		case <-e.done:
			if e.err == nil && now.Before(e.exp) {
				c.mu.Unlock()
				return e.val, nil
			}
		default:
			c.mu.Unlock()
			select {
			case <-e.done:
				// The call belonged to another caller and its context ended;
				// this caller's is still live, so it makes its own call.
				if canceled(e.err) && ctx.Err() == nil {
					return c.do(ctx, key, ttl, fn)
				}
				return e.val, e.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	if len(c.m) >= maxCacheEntries {
		c.sweep(now)
		if len(c.m) >= maxCacheEntries && !c.evictOldest() {
			c.mu.Unlock()
			return fn()
		}
	}
	e := &entry{done: make(chan struct{})}
	c.m[key] = e
	c.mu.Unlock()

	e.val, e.err = fn()
	e.exp = time.Now().Add(ttl)
	close(e.done)
	if e.err != nil {
		c.mu.Lock()
		if c.m[key] == e {
			delete(c.m, key)
		}
		c.mu.Unlock()
	}
	return e.val, e.err
}

func (c *cache) sweep(now time.Time) {
	for k, e := range c.m {
		select {
		case <-e.done:
			if e.err != nil || !now.Before(e.exp) {
				delete(c.m, k)
			}
		default:
		}
	}
}

// evictOldest drops the finished entry that expires first; it reports false when every entry is still in flight.
func (c *cache) evictOldest() bool {
	var oldest string
	var exp time.Time
	found := false
	for k, e := range c.m {
		select {
		case <-e.done:
			if !found || e.exp.Before(exp) {
				oldest, exp, found = k, e.exp, true
			}
		default:
		}
	}
	if found {
		delete(c.m, oldest)
	}
	return found
}

func canceled(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
