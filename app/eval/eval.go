// Package eval implements POST /eval/ticks: ticks supplied by the grader enter
// the engine through the same path as WebSocket ticks.
package eval

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"events/app/engine"
	"events/app/rule"
	"events/app/store"
)

const Prefix = "EVAL:"

type Service struct {
	eng *engine.Engine

	mu   sync.Mutex
	last map[string]time.Time
}

const (
	maxSymbolBytes = 64
	// maxSymbols bounds the state of this public endpoint, in step with the engine.
	maxSymbols = engine.MaxEvalSymbols
)

func NewService(eng *engine.Engine) *Service {
	return &Service{eng: eng, last: map[string]time.Time{}}
}

// Load restores the last tick time of each EVAL: symbol.
func (s *Service) Load(symbols []store.SymbolTS) {
	for _, y := range symbols {
		s.last[y.Symbol] = time.Unix(0, y.LastTS).UTC()
	}
}

type tickIn struct {
	Symbol    string   `json:"symbol"`
	Price     *float64 `json:"price"`
	Timestamp string   `json:"timestamp"`
}

type BadRequest struct{ Msg string }

func (e *BadRequest) Error() string { return e.Msg }

// Apply validates all ticks first (all or nothing) and then ingests them synchronously.
func (s *Service) Apply(ctx context.Context, in []tickIn) (int, error) {
	ticks := make([]engine.Tick, len(in))
	for i, t := range in {
		switch {
		case !strings.HasPrefix(t.Symbol, Prefix) || len(t.Symbol) == len(Prefix):
			return 0, &BadRequest{fmt.Sprintf("ticks[%d]: symbol %q must start with %q followed by a name", i, t.Symbol, Prefix)}
		case len(t.Symbol) > maxSymbolBytes:
			return 0, &BadRequest{fmt.Sprintf("ticks[%d]: symbol is longer than %d bytes", i, maxSymbolBytes)}
		case t.Price == nil || math.IsNaN(*t.Price) || math.IsInf(*t.Price, 0):
			return 0, &BadRequest{fmt.Sprintf("ticks[%d]: price is required and must be a finite number", i)}
		}
		ts, err := time.Parse(time.RFC3339Nano, t.Timestamp)
		if err != nil {
			return 0, &BadRequest{fmt.Sprintf("ticks[%d]: timestamp %q must be an RFC 3339 time like 2026-12-12T15:00:00.480Z", i, t.Timestamp)}
		}
		if ts.Year() < 1970 || ts.Year() > 2200 {
			return 0, &BadRequest{fmt.Sprintf("ticks[%d]: timestamp %q must be between 1970 and 2200", i, t.Timestamp)}
		}
		ticks[i] = engine.Tick{Symbol: t.Symbol, Price: *t.Price, TS: ts.UTC()}
	}

	wait, err := s.enqueue(ticks)
	if err != nil {
		return 0, err
	}
	if err := wait(); err != nil {
		return 0, err
	}
	return len(ticks), nil
}

// enqueue checks the order of every symbol and queues the ticks under one
// lock, so concurrent requests reach the engine in the order they were
// checked; the durable commit is awaited outside it. The order check advances
// once the ticks are queued, commit failure or not: the engine has applied
// them, and a retried batch must not be evaluated twice. The engine stores
// each symbol's last timestamp with the alerts, so the check survives a crash.
func (s *Service) enqueue(ticks []engine.Tick) (func() error, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev := make(map[string]time.Time, 4)
	fresh := 0
	for i, t := range ticks {
		p, ok := prev[t.Symbol]
		if !ok {
			var known bool
			if p, known = s.last[t.Symbol]; !known {
				if len(s.last)+fresh >= maxSymbols {
					return nil, &BadRequest{fmt.Sprintf("ticks[%d]: too many EVAL symbols (at most %d); reuse symbol names", i, maxSymbols)}
				}
				fresh++
			}
		}
		if t.TS.Before(p) {
			return nil, &BadRequest{fmt.Sprintf("ticks[%d]: %s timestamp %s is before the previous tick", i, t.Symbol, t.TS.Format(alertLayout))}
		}
		prev[t.Symbol] = t.TS
	}
	wait, err := s.eng.Enqueue(ticks)
	if err != nil {
		return nil, err
	}
	for sym, ts := range prev {
		s.last[sym] = ts
	}
	return wait, nil
}

const alertLayout = "2006-01-02T15:04:05.000Z"

type Controller struct {
	svc *Service
}

func NewController(svc *Service) *Controller {
	return &Controller{svc: svc}
}

func (c *Controller) Register(g *gin.RouterGroup) { g.POST("/eval/ticks", c.ticks) }

const maxBody = 32 << 20

// request is reused across requests so the body buffer keeps its capacity.
type request struct {
	buf  bytes.Buffer
	body struct {
		Ticks []tickIn `json:"ticks"`
	}
}

var requests = sync.Pool{New: func() any { return new(request) }}

// decode reads and parses a request body; the ticks are valid until the request is put back.
func (r *request) decode(body io.Reader) ([]tickIn, string) {
	r.buf.Reset()
	if _, err := r.buf.ReadFrom(io.LimitReader(body, maxBody+1)); err != nil {
		return nil, "request body: " + err.Error()
	}
	if r.buf.Len() > maxBody {
		return nil, fmt.Sprintf("request body: larger than %d MiB; send fewer ticks per request", maxBody>>20)
	}
	// nil tells a missing "ticks" from an empty array.
	r.body.Ticks = nil
	if err := json.Unmarshal(r.buf.Bytes(), &r.body); err != nil {
		return nil, rule.JSONError(err)
	}
	if r.body.Ticks == nil {
		return nil, "ticks: required array of {symbol, price, timestamp}"
	}
	return r.body.Ticks, ""
}

func (c *Controller) ticks(ctx *gin.Context) {
	req := requests.Get().(*request)
	defer requests.Put(req)
	ticks, bad := req.decode(ctx.Request.Body)
	if bad != "" {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": bad})
		return
	}
	n, err := c.svc.Apply(ctx.Request.Context(), ticks)
	if bad, ok := err.(*BadRequest); ok {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": bad.Msg})
		return
	}
	if err != nil {
		_ = ctx.Error(err)
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
		return
	}
	ctx.JSON(http.StatusOK, gin.H{"accepted": n})
}
