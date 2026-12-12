// Package eval implements POST /eval/ticks: ticks supplied by the grader enter
// the engine through the same path as WebSocket ticks.
package eval

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"events/app/engine"
	"events/app/platform/sqlite"
)

const Prefix = "EVAL:"

type Service struct {
	eng *engine.Engine
	db  *sqlite.DB

	mu   sync.Mutex
	last map[string]time.Time
}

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
		case t.Price == nil || math.IsNaN(*t.Price) || math.IsInf(*t.Price, 0):
			return 0, &BadRequest{fmt.Sprintf("ticks[%d]: price is required and must be a finite number", i)}
		}
		ts, err := time.Parse(time.RFC3339Nano, t.Timestamp)
		if err != nil {
			return 0, &BadRequest{fmt.Sprintf("ticks[%d]: timestamp %q must be an RFC 3339 time like 2026-12-12T15:00:00.480Z", i, t.Timestamp)}
		}
		ticks[i] = engine.Tick{Symbol: t.Symbol, Price: *t.Price, TS: ts.UTC()}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	prev := make(map[string]time.Time, 4)
	for i, t := range ticks {
		p, ok := prev[t.Symbol]
		if !ok {
			p = s.last[t.Symbol]
		}
		if t.TS.Before(p) {
			return 0, &BadRequest{fmt.Sprintf("ticks[%d]: %s timestamp %s is before the previous tick", i, t.Symbol, t.TS.Format(alertLayout))}
		}
		prev[t.Symbol] = t.TS
	}
	if err := s.eng.Ingest(ticks, true); err != nil {
		return 0, err
	}
	if err := s.db.Tx(ctx, func(tx *sql.Tx) error {
		for sym, ts := range prev {
			if _, err := tx.ExecContext(ctx, `INSERT INTO symbol_state (symbol, last_ts) VALUES (?,?)
				ON CONFLICT(symbol) DO UPDATE SET last_ts=excluded.last_ts`, sym, ts.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return 0, err
	}
	for sym, ts := range prev {
		s.last[sym] = ts
	}
	return len(ticks), nil
}

const alertLayout = "2006-01-02T15:04:05.000Z"

type Controller struct {
	svc   *Service
	token string
}

func NewController(svc *Service, token string) *Controller {
	return &Controller{svc: svc, token: token}
}

func (c *Controller) Register(g *gin.RouterGroup) { g.POST("/eval/ticks", c.ticks) }

func (c *Controller) authorized(ctx *gin.Context) bool {
	h := ctx.GetHeader("Authorization")
	tok, ok := strings.CutPrefix(h, "Bearer ")
	return ok && c.token != "" && subtle.ConstantTimeCompare([]byte(tok), []byte(c.token)) == 1
}

func (c *Controller) ticks(ctx *gin.Context) {
	if !c.authorized(ctx) {
		ctx.JSON(http.StatusUnauthorized, gin.H{"error": "missing or invalid bearer token: send Authorization: Bearer <token>"})
		return
	}
	var body struct {
		Ticks []tickIn `json:"ticks"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(ctx.Writer, ctx.Request.Body, 32<<20))
	if err := dec.Decode(&body); err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON: " + err.Error()})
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
