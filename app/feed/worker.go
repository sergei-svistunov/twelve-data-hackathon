// Package feed streams real-time prices from the Twelve Data WebSocket into the engine.
package feed

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"events/app/engine"
	"events/app/rule"
	tdfeed "events/internal/feed"
)

const (
	heartbeatEvery = 10 * time.Second
	// readTimeout drops a connection that went silent (half-open TCP): the
	// server answers every heartbeat, so 30 s without a message is a dead link.
	readTimeout = 30 * time.Second
	retryFirst  = time.Minute
	retryMax    = 30 * time.Minute
)

type Worker struct {
	url string
	eng *engine.Engine
	log *slog.Logger
	// lastRead is the UnixNano time of the latest message of the session.
	lastRead atomic.Int64

	mu sync.Mutex
	// All symbol maps are keyed by rule.SymbolKey, because the server ignores
	// case: eur/usd and EUR/USD are one subscription with one reference count.
	// spell is the spelling sent to the server, the first one seen.
	refs    map[string]int
	spell   map[string]string
	wake    chan struct{}
	pending map[string]bool
	// drop holds symbols to unsubscribe. Both sets are written to the socket
	// only by the maintain goroutine, so a subscribe and an unsubscribe of one
	// symbol cannot reach the server in the wrong order.
	drop map[string]bool
	// failed holds symbols the server refused (plan or exchange entitlement)
	// with the time of the next attempt; they are retried with backoff.
	failed map[string]retry
}

type retry struct {
	at    time.Time
	delay time.Duration
}

func NewWorker(url string, eng *engine.Engine, log *slog.Logger) *Worker {
	return &Worker{
		url: url, eng: eng, log: log, refs: map[string]int{}, spell: map[string]string{}, wake: make(chan struct{}, 1),
		pending: map[string]bool{}, drop: map[string]bool{}, failed: map[string]retry{},
	}
}

var apiKeyParam = regexp.MustCompile(`(?i)(apikey=)[^&\s"]+`)

// redact hides the API key, which travels in the connection URL and can appear in dial errors.
func redact(err error) string {
	return apiKeyParam.ReplaceAllString(err.Error(), "${1}REDACTED")
}

// IsReal reports whether a symbol comes from the WebSocket; EVAL: symbols never do.
func IsReal(symbol string) bool { return !strings.HasPrefix(symbol, "EVAL:") }

// Subscribe adds interest in symbols; the first interested rule triggers a WS subscribe.
func (w *Worker) Subscribe(symbols []string) {
	w.mu.Lock()
	for _, s := range symbols {
		if !IsReal(s) {
			continue
		}
		k := rule.SymbolKey(s)
		if w.refs[k]++; w.refs[k] == 1 {
			w.spell[k] = s
			w.pending[k] = true
			delete(w.drop, k)
		}
	}
	w.mu.Unlock()
	w.poke()
}

func (w *Worker) Unsubscribe(symbols []string) {
	w.mu.Lock()
	for _, s := range symbols {
		if !IsReal(s) {
			continue
		}
		k := rule.SymbolKey(s)
		if w.refs[k]--; w.refs[k] <= 0 {
			delete(w.refs, k)
			delete(w.pending, k)
			delete(w.failed, k)
			w.drop[k] = true
		}
	}
	w.mu.Unlock()
	w.poke()
}

// Failed is the number of wanted symbols the server currently refuses.
func (w *Worker) Failed() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.failed)
}

func (w *Worker) poke() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *Worker) send(conn *websocket.Conn, action string, symbols []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msg := []byte(`{"action":"heartbeat"}`)
	if action != "heartbeat" {
		msg, _ = json.Marshal(map[string]any{"action": action, "params": map[string]string{"symbols": strings.Join(symbols, ",")}})
	}
	if err := conn.Write(ctx, websocket.MessageText, msg); err != nil {
		w.log.Warn("feed write", "action", action, "err", err)
	}
}

// Run connects, subscribes and reconnects with backoff until ctx is done.
func (w *Worker) Run(ctx context.Context) {
	backoff := 200 * time.Millisecond
	for ctx.Err() == nil {
		started := time.Now()
		err := w.session(ctx)
		if ctx.Err() != nil {
			return
		}
		w.log.Warn("feed session ended", "err", redact(err))
		if time.Since(started) > 20*time.Second {
			backoff = 200 * time.Millisecond
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func (w *Worker) session(ctx context.Context) error {
	conn, _, err := websocket.Dial(ctx, w.url, nil)
	if err != nil {
		return err
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(1 << 20)

	w.mu.Lock()
	all := make([]string, 0, len(w.refs))
	for k := range w.refs {
		all = append(all, w.spell[k])
	}
	// A new connection starts with no subscriptions: subscribe what is wanted now.
	w.pending, w.drop = map[string]bool{}, map[string]bool{}
	for k := range w.spell {
		if w.refs[k] == 0 {
			delete(w.spell, k)
		}
	}
	w.failed = map[string]retry{}
	w.mu.Unlock()
	sort.Strings(all)
	w.subscribeChunks(conn, all)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w.lastRead.Store(time.Now().UnixNano())
	go w.maintain(ctx, conn)

	var (
		p     tdfeed.Price
		buf   bytes.Buffer
		names = map[string]string{}
		tick  = make([]engine.Tick, 1)
	)
	// Reader(ctx) with a cancelable ctx registers a cancel hook per message;
	// one hook for the whole connection does the same job.
	defer context.AfterFunc(ctx, func() { _ = conn.CloseNow() })()
	for {
		_, rd, err := conn.Reader(context.Background())
		if err != nil {
			return err
		}
		buf.Reset()
		if _, err := buf.ReadFrom(rd); err != nil {
			return err
		}
		recv := time.Now()
		w.lastRead.Store(recv.UnixNano())
		msg := buf.Bytes()
		if !tdfeed.ParsePrice(msg, &p) {
			w.control(msg)
			continue
		}
		tick[0] = engine.Tick{Symbol: intern(names, p.Sym), Price: p.Price, TS: tickTime(p.TS), Recv: recv}
		_ = w.eng.Ingest(tick, false)
	}
}

// intern returns the symbol's match key (rule.SymbolKey) without allocating
// once seen; the map lives as long as one connection and holds only symbols it streamed.
func intern(names map[string]string, b []byte) string {
	if s, ok := names[string(b)]; ok {
		return s
	}
	s := string(b)
	names[s] = rule.SymbolKey(s)
	return names[s]
}

type subscribeStatus struct {
	Event   string `json:"event"`
	Status  string `json:"status"`
	Success []struct {
		Symbol string `json:"symbol"`
	} `json:"success"`
	Fails []struct {
		Symbol  string `json:"symbol"`
		Message string `json:"message"`
	} `json:"fails"`
}

// control handles non-price events; subscribe-status fails are logged and retried later.
func (w *Worker) control(msg []byte) {
	var st subscribeStatus
	if json.Unmarshal(msg, &st) != nil || st.Event != "subscribe-status" {
		return
	}
	if len(st.Fails) == 0 {
		w.log.Info("feed subscribed", "symbols", len(st.Success))
		return
	}
	now := time.Now()
	w.mu.Lock()
	for _, f := range st.Fails {
		k := rule.SymbolKey(f.Symbol)
		if w.refs[k] == 0 {
			continue
		}
		r := w.failed[k]
		r.delay = min(max(r.delay*2, retryFirst), retryMax)
		r.at = now.Add(r.delay)
		w.failed[k] = r
	}
	for _, s := range st.Success {
		delete(w.failed, rule.SymbolKey(s.Symbol))
	}
	total := len(w.failed)
	w.mu.Unlock()
	w.log.Warn("feed subscribe refused", "ok", len(st.Success), "failed", len(st.Fails), "failed_total", total,
		"first", st.Fails[0].Symbol, "reason", st.Fails[0].Message)
}

// maintain sends heartbeats, subscribes to symbols added while connected and
// retries refused ones when their backoff expires.
func (w *Worker) maintain(ctx context.Context, conn *websocket.Conn) {
	hb := time.NewTicker(heartbeatEvery)
	defer hb.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-hb.C:
			if silent := now.Sub(time.Unix(0, w.lastRead.Load())); silent > readTimeout {
				w.log.Warn("feed silent, reconnecting", "for", silent.Round(time.Second))
				_ = conn.CloseNow()
				return
			}
			w.send(conn, "heartbeat", nil)
			w.mu.Lock()
			for s, r := range w.failed {
				if now.After(r.at) {
					w.pending[s] = true
					r.at = now.Add(r.delay)
					w.failed[s] = r
				}
			}
			due := len(w.pending) > 0
			w.mu.Unlock()
			if due {
				w.poke()
			}
		case <-w.wake:
			w.mu.Lock()
			add := make([]string, 0, len(w.pending))
			for k := range w.pending {
				add = append(add, w.spell[k])
			}
			drop := make([]string, 0, len(w.drop))
			for k := range w.drop {
				drop = append(drop, w.spell[k])
				if w.refs[k] == 0 {
					delete(w.spell, k)
				}
			}
			w.pending, w.drop = map[string]bool{}, map[string]bool{}
			w.mu.Unlock()
			sort.Strings(drop)
			if len(drop) > 0 {
				w.send(conn, "unsubscribe", drop)
			}
			sort.Strings(add)
			w.subscribeChunks(conn, add)
		}
	}
}

func (w *Worker) subscribeChunks(conn *websocket.Conn, symbols []string) {
	const chunk = 100
	for len(symbols) > 0 {
		n := min(chunk, len(symbols))
		w.send(conn, "subscribe", symbols[:n])
		symbols = symbols[n:]
	}
}

func tickTime(ts int64) time.Time {
	if ts <= 0 {
		return time.Now().UTC()
	}
	if ts > 1e11 {
		return time.UnixMilli(ts).UTC()
	}
	return time.Unix(ts, 0).UTC()
}
