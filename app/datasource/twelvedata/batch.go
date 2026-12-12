package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// MaxBatch is the most symbols /time_series and the indicator endpoints
	// take in one request (more is a 414); the request still costs 1 credit.
	MaxBatch = 120
	// batchWindow is how long the first request of a batch waits for others.
	batchWindow = 50 * time.Millisecond
	// maxSymbolsQuery bounds the encoded symbol list: the API's nginx answers
	// 414 for long URLs (22 KB failed, 8 KB passed).
	maxSymbolsQuery = 6000
	// maxBatchRows bounds the rows of one answer (about 120 bytes each).
	maxBatchRows = 200_000
)

// batch collects requests to one endpoint that differ only in symbol and
// outputsize. It is sent as one call for all its symbols with the largest
// outputsize, and each caller gets its symbol's part of the answer.
type batch struct {
	key, endpoint string
	q             url.Values
	size, qlen    int
	prio          Priority
	syms          []string
	waiters       map[string][]*batchWaiter
	live          int
	sent          bool
	timer         *time.Timer
	ctx           context.Context
	cancel        context.CancelFunc
	stops         []func() bool
}

type batchWaiter struct {
	done chan struct{}
	body json.RawMessage
	err  error
}

type batcher struct {
	mu   sync.Mutex
	open map[string]*batch
}

// fetch returns the answer for one symbol of a batchable endpoint, shaped
// like a single-symbol answer. q holds every parameter except symbol and
// outputsize.
func (c *Client) fetch(ctx context.Context, endpoint string, q url.Values, symbol string, size int) (json.RawMessage, error) {
	if c.key == "" {
		return nil, ErrNoAPIKey
	}
	w := &batchWaiter{done: make(chan struct{})}
	key := endpoint + "?" + q.Encode()
	bt := &c.batches
	bt.mu.Lock()
	if bt.open == nil {
		bt.open = make(map[string]*batch)
	}
	b := bt.open[key]
	if b == nil {
		bctx, cancel := context.WithCancel(context.Background())
		b = &batch{key: key, endpoint: endpoint, q: q, prio: Background, waiters: map[string][]*batchWaiter{}, ctx: bctx, cancel: cancel}
		bt.open[key] = b
		b.timer = time.AfterFunc(batchWindow, func() { c.send(b) })
	}
	if _, ok := b.waiters[symbol]; !ok {
		b.syms = append(b.syms, symbol)
		b.qlen += len(url.QueryEscape(symbol)) + 3
	}
	b.waiters[symbol] = append(b.waiters[symbol], w)
	b.size = max(b.size, size)
	b.prio = min(b.prio, priorityOf(ctx))
	// The call is canceled only when every caller has given up on it.
	b.live++
	b.stops = append(b.stops, context.AfterFunc(ctx, func() {
		bt.mu.Lock()
		b.live--
		if b.live == 0 {
			// Nobody is left: the call is canceled, and later callers must
			// open a fresh batch rather than join this one.
			if !b.sent {
				b.sent = true
				if bt.open[b.key] == b {
					delete(bt.open, b.key)
				}
				b.timer.Stop()
			}
			b.cancel()
		}
		bt.mu.Unlock()
	}))
	full := len(b.syms) == MaxBatch || b.qlen >= maxSymbolsQuery || len(b.syms)*b.size >= maxBatchRows
	if full {
		delete(bt.open, key)
	}
	bt.mu.Unlock()
	if full {
		b.timer.Stop()
		go c.send(b)
	}
	select {
	case <-w.done:
		return w.body, w.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Client) send(b *batch) {
	bt := &c.batches
	bt.mu.Lock()
	if b.sent {
		bt.mu.Unlock()
		return
	}
	b.sent = true
	if bt.open[b.key] == b {
		delete(bt.open, b.key)
	}
	bt.mu.Unlock()
	defer b.cancel()
	for _, stop := range b.stops {
		defer stop()
	}

	q := make(url.Values, len(b.q)+2)
	for k, v := range b.q {
		q[k] = v
	}
	q.Set("symbol", strings.Join(b.syms, ","))
	q.Set("outputsize", strconv.Itoa(b.size))
	body, err := c.get(WithPriority(b.ctx, b.prio), b.endpoint, q)
	parts := map[string]json.RawMessage{}
	switch {
	case err != nil:
	case len(b.syms) == 1:
		parts[b.syms[0]] = body
	default:
		// Several symbols come back keyed as sent, each with its own status.
		if json.Unmarshal(body, &parts) != nil {
			err = errors.New("twelvedata: " + b.endpoint + ": invalid batch answer")
		}
	}
	for sym, ws := range b.waiters {
		part, perr := parts[sym], err
		if perr == nil {
			perr = c.entryError(part)
			if part == nil {
				perr = errors.New("twelvedata: " + b.endpoint + ": no answer for " + sym)
			}
		}
		for _, w := range ws {
			w.body, w.err = part, perr
			close(w.done)
		}
	}
}

// entryError is the error a batch answer reports for one symbol.
func (c *Client) entryError(part json.RawMessage) error {
	var env struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
	}
	if json.Unmarshal(part, &env) != nil || env.Status != "error" && env.Code < 400 {
		return nil
	}
	if env.Code < 400 {
		env.Code = 502
	}
	return &APIError{Code: env.Code, Message: c.redact(env.Message)}
}
