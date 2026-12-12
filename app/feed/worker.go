// Package feed streams real-time prices from the Twelve Data WebSocket into the engine.
package feed

import (
	"context"
	"encoding/json"
	"log/slog"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"events/app/engine"
	tdfeed "events/internal/feed"
)

const (
	heartbeatEvery = 10 * time.Second
	maxBatch       = 512
)

type Worker struct {
	url string
	eng *engine.Engine
	log *slog.Logger

	mu      sync.Mutex
	refs    map[string]int
	conn    *websocket.Conn
	wake    chan struct{}
	pending map[string]bool
}

func NewWorker(url string, eng *engine.Engine, log *slog.Logger) *Worker {
	return &Worker{url: url, eng: eng, log: log, refs: map[string]int{}, wake: make(chan struct{}, 1), pending: map[string]bool{}}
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
		if w.refs[s]++; w.refs[s] == 1 {
			w.pending[s] = true
		}
	}
	w.mu.Unlock()
	w.poke()
}

func (w *Worker) Unsubscribe(symbols []string) {
	var drop []string
	w.mu.Lock()
	for _, s := range symbols {
		if !IsReal(s) {
			continue
		}
		if w.refs[s]--; w.refs[s] <= 0 {
			delete(w.refs, s)
			delete(w.pending, s)
			drop = append(drop, s)
		}
	}
	conn := w.conn
	w.mu.Unlock()
	if conn != nil && len(drop) > 0 {
		w.send(conn, "unsubscribe", drop)
	}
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
	defer conn.CloseNow()
	conn.SetReadLimit(1 << 20)

	w.mu.Lock()
	w.conn = conn
	all := make([]string, 0, len(w.refs))
	for s := range w.refs {
		all = append(all, s)
	}
	w.pending = map[string]bool{}
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.conn = nil
		w.mu.Unlock()
	}()
	sort.Strings(all)
	w.subscribeChunks(conn, all)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go w.maintain(ctx, conn)

	var p tdfeed.Price
	batch := make([]engine.Tick, 0, maxBatch)
	for {
		_, msg, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		if !tdfeed.ParsePrice(msg, &p) {
			continue
		}
		batch = append(batch[:0], engine.Tick{Symbol: string(p.Sym), Price: p.Price, TS: tickTime(p.TS)})
		_ = w.eng.Ingest(batch, false)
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

// maintain sends heartbeats and subscribes to symbols added while connected.
func (w *Worker) maintain(ctx context.Context, conn *websocket.Conn) {
	hb := time.NewTicker(heartbeatEvery)
	defer hb.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-hb.C:
			w.send(conn, "heartbeat", nil)
		case <-w.wake:
			w.mu.Lock()
			add := make([]string, 0, len(w.pending))
			for s := range w.pending {
				add = append(add, s)
			}
			w.pending = map[string]bool{}
			w.mu.Unlock()
			sort.Strings(add)
			w.subscribeChunks(conn, add)
		}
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
