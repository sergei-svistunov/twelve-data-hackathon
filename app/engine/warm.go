package engine

import (
	"sync"
	"time"

	"events/app/market"
)

const (
	// warmWorkers fetch together so warm-ups of one interval share a
	// /time_series batch (up to 120 symbols per credit).
	warmWorkers  = 120
	warmAttempts = 3
	warmBackoff  = 5 * time.Second
	warmSlow     = 10 * time.Minute
)

type warmKey struct{ symbol, interval string }

type warmReq struct {
	s         *shard
	n         int
	attempt   int
	notBefore time.Time
	// canceled is set under warmer.mu when the last rule needing the key
	// goes while the fetch is in flight, so a failure is not retried.
	canceled bool
}

type warmup struct {
	symbol, interval string
	candles          []market.Candle
}

// warmer fetches indicator history for real symbols in the background, most
// watched symbols first. Shards only enqueue under a short lock, so a burst of
// thousands of warm-ups never blocks the tick path; the request rate is up to
// the CandleSource's limiter.
type warmer struct {
	e        *Engine
	mu       sync.Mutex
	pending  map[warmKey]*warmReq
	inflight map[warmKey]*warmReq
	nrules   map[string]int
	wake     chan struct{}
}

func newWarmer(e *Engine) *warmer {
	return &warmer{e: e, pending: map[warmKey]*warmReq{}, inflight: map[warmKey]*warmReq{}, nrules: map[string]int{}, wake: make(chan struct{}, 1)}
}

func (w *warmer) start() {
	for range warmWorkers {
		if !w.e.beginWork() {
			return
		}
		go func() {
			defer w.e.work.Done()
			w.loop()
		}()
	}
}

// rules tracks how many rules watch a real symbol; it is the fetch priority.
func (w *warmer) rules(symbol string, delta int) {
	if persisted(symbol) {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if n := w.nrules[symbol] + delta; n > 0 {
		w.nrules[symbol] = n
	} else {
		delete(w.nrules, symbol)
	}
}

func (w *warmer) request(s *shard, symbol, interval string, n int) {
	w.mu.Lock()
	k := warmKey{symbol, interval}
	if r := w.pending[k]; r != nil {
		r.n = max(r.n, n)
	} else {
		w.pending[k] = &warmReq{s: s, n: n}
	}
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *warmer) cancel(symbol, interval string) {
	w.mu.Lock()
	k := warmKey{symbol, interval}
	delete(w.pending, k)
	if r := w.inflight[k]; r != nil {
		r.canceled = true
	}
	w.mu.Unlock()
}

// next pops the ready request whose symbol has the most rules.
func (w *warmer) next() (warmKey, *warmReq, time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	var best warmKey
	var br *warmReq
	wait := time.Duration(0)
	for k, r := range w.pending {
		// One fetch per (symbol, interval) at a time, so cancel always
		// finds the one in flight; the next starts when it is done.
		if w.inflight[k] != nil {
			continue
		}
		if d := r.notBefore.Sub(now); d > 0 {
			if wait == 0 || d < wait {
				wait = d
			}
			continue
		}
		if br == nil || w.nrules[k.symbol] > w.nrules[best.symbol] {
			best, br = k, r
		}
	}
	if br != nil {
		delete(w.pending, best)
		w.inflight[best] = br
	}
	return best, br, wait
}

func (w *warmer) loop() {
	ctx := w.e.ctx
	for {
		k, r, wait := w.next()
		if r == nil {
			var timer <-chan time.Time
			if wait > 0 {
				timer = time.After(wait)
			}
			select {
			case <-w.wake:
			case <-timer:
			case <-ctx.Done():
				return
			}
			continue
		}
		cs, err := w.e.Candles.Candles(ctx, k.symbol, k.interval, r.n)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			// Quick retries first, then one every warmSlow for as long as a
			// rule needs the history (cancel drops it when the rules go).
			delay := warmSlow
			if r.attempt++; r.attempt < warmAttempts {
				delay = warmBackoff << (r.attempt - 1)
			}
			r.notBefore = time.Now().Add(delay)
		}
		// One critical section: a cancel either sees the request in flight
		// or finds it gone for good, never re-queued behind its back.
		w.mu.Lock()
		if w.inflight[k] == r {
			delete(w.inflight, k)
		}
		canceled := r.canceled
		if err != nil && !canceled {
			if p := w.pending[k]; p != nil {
				p.n = max(p.n, r.n)
			} else {
				w.pending[k] = r
			}
		}
		w.mu.Unlock()
		select {
		case w.wake <- struct{}{}:
		default:
		}
		if canceled {
			continue
		}
		if err != nil {
			w.e.log.Warn("warm-up fetch failed", "symbol", k.symbol, "interval", k.interval, "attempt", r.attempt, "err", err)
			continue
		}
		select {
		case r.s.in <- warmup{symbol: k.symbol, interval: k.interval, candles: cs}:
		case <-ctx.Done():
			return
		}
	}
}
