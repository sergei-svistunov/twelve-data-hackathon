// Package eval implements POST /eval/ticks: ticks supplied by the grader enter
// the engine through the same path as WebSocket ticks.
package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"events/app/engine"
	"events/app/platform/sqlite"
	"events/app/rule"
)

const Prefix = "EVAL:"

type Service struct {
	eng *engine.Engine
	db  *sqlite.DB

	mu   sync.Mutex
	last map[string]time.Time
}

const (
	maxSymbolBytes = 64
	// maxSymbols bounds the state of this public endpoint, in step with the engine.
	maxSymbols = engine.MaxEvalSymbols
)

func NewService(eng *engine.Engine, db *sqlite.DB) *Service {
	return &Service{eng: eng, db: db, last: map[string]time.Time{}}
}

func (s *Service) Load(ctx context.Context) error {
	rows, err := s.db.R.QueryContext(ctx, `SELECT symbol, last_ts FROM symbol_state`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var sym string
		var ts int64
		if err := rows.Scan(&sym, &ts); err != nil {
			return err
		}
		s.last[sym] = time.Unix(0, ts).UTC()
	}
	return rows.Err()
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
					return 0, &BadRequest{fmt.Sprintf("ticks[%d]: too many EVAL symbols (at most %d); reuse symbol names", i, maxSymbols)}
				}
				fresh++
			}
		}
		if t.TS.Before(p) {
			return 0, &BadRequest{fmt.Sprintf("ticks[%d]: %s timestamp %s is before the previous tick", i, t.Symbol, t.TS.Format(alertLayout))}
		}
		prev[t.Symbol] = t.TS
	}
	// The engine stores each symbol's last timestamp in the same transaction
	// as the alerts, so the ordering check survives a crash at any point. The
	// in-memory check advances even if the commit failed: the engine has
	// applied the ticks, and a retried batch must not be evaluated twice.
	err := s.eng.Ingest(ticks, true)
	if !errors.Is(err, engine.ErrStopped) {
		for sym, ts := range prev {
			s.last[sym] = ts
		}
	}
	if err != nil {
		return 0, err
	}
	for sym, ts := range prev {
		s.last[sym] = ts
	}
	return len(ticks), nil
}

const alertLayout = "2006-01-02T15:04:05.000Z"

type Controller struct {
	svc *Service
}

func NewController(svc *Service) *Controller {
	return &Controller{svc: svc}
}

func (c *Controller) Register(g *gin.RouterGroup) { g.POST("/eval/ticks", c.ticks) }

func (c *Controller) ticks(ctx *gin.Context) {
	var body struct {
		Ticks []tickIn `json:"ticks"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(ctx.Writer, ctx.Request.Body, 32<<20))
	if err := dec.Decode(&body); err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": rule.JSONError(err)})
		return
	}
	if body.Ticks == nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "ticks: required array of {symbol, price, timestamp}"})
		return
	}
	n, err := c.svc.Apply(ctx.Request.Context(), body.Ticks)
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
