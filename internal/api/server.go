package api

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"events/internal/alerts"
	"events/internal/engine"
	"events/internal/feed"
	"events/internal/stats"
	"events/internal/symbols"
)

//go:embed static
var static embed.FS

type Server struct {
	Eng   *engine.Engine
	Hub   *alerts.Hub
	Syms  *symbols.Registry
	Users *symbols.Registry
	Store *Store
	Feeds []*feed.Client

	FireLatency    stats.Hist // tick ingest -> rule fired
	DeliverLatency stats.Hist // tick ingest -> written to client socket

	rate atomic.Pointer[rates]
}

type rates struct {
	TicksPerSec  float64 `json:"ticks_per_sec"`
	AlertsPerSec float64 `json:"alerts_per_sec"`
	MsgsPerSec   float64 `json:"msgs_per_sec"`
}

func New(eng *engine.Engine, hub *alerts.Hub, syms *symbols.Registry, feeds []*feed.Client) *Server {
	s := &Server{Eng: eng, Hub: hub, Syms: syms, Users: symbols.New(), Store: NewStore(), Feeds: feeds}
	s.rate.Store(&rates{})
	hub.OnPublish = s.onPublish
	return s
}

func (s *Server) onPublish(e *alerts.Event) {
	s.FireLatency.Record(e.Fired - e.Recv)
	if r := s.Store.Get(e.Rule.ID); r != nil {
		r.firedPrice.Store(math.Float64bits(e.Price))
		r.firedAt.Store(e.Fired)
		r.status.CompareAndSwap(StatusActive, StatusFired)
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	sub, _ := fs.Sub(static, "static")
	mux.Handle("GET /", http.FileServerFS(sub))
	mux.HandleFunc("POST /api/rules", s.createRule)
	mux.HandleFunc("POST /api/rules/bulk", s.bulkRules)
	mux.HandleFunc("GET /api/rules", s.listRules)
	mux.HandleFunc("DELETE /api/rules/{id}", s.deleteRule)
	mux.HandleFunc("GET /api/stats", s.stats)
	mux.HandleFunc("GET /api/symbols", s.symbols)
	mux.HandleFunc("GET /ws", s.ws)
	return mux
}

// SampleRates updates per-second rates until ctx is done.
func (s *Server) SampleRates(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	prev := s.Eng.Stats()
	prevMsgs := s.feedMsgs()
	prevT := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			cur := s.Eng.Stats()
			msgs := s.feedMsgs()
			dt := now.Sub(prevT).Seconds()
			s.rate.Store(&rates{
				TicksPerSec:  float64(cur.Ticks-prev.Ticks) / dt,
				AlertsPerSec: float64(cur.Fired-prev.Fired) / dt,
				MsgsPerSec:   float64(msgs-prevMsgs) / dt,
			})
			prev, prevMsgs, prevT = cur, msgs, now
		}
	}
}

func (s *Server) feedMsgs() uint64 {
	var n uint64
	for _, f := range s.Feeds {
		n += f.Stats.Msgs.Load()
	}
	return n
}

type ruleReq struct {
	User   string  `json:"user"`
	Symbol string  `json:"symbol"`
	Kind   string  `json:"kind"`
	Level  float64 `json:"level"`
}

type ruleResp struct {
	ID         uint64  `json:"id"`
	User       string  `json:"user"`
	Symbol     string  `json:"symbol"`
	Kind       string  `json:"kind"`
	Level      float64 `json:"level"`
	Created    int64   `json:"created"`
	Status     string  `json:"status"`
	FiredPrice float64 `json:"fired_price,omitempty"`
	FiredAt    int64   `json:"fired_at,omitempty"`
	LastPrice  float64 `json:"last_price,omitempty"`
}

var statusNames = [...]string{"active", "fired", "deleted"}

func (s *Server) resp(r *RuleInfo) ruleResp {
	st := r.status.Load()
	out := ruleResp{ID: r.ID, User: r.User, Symbol: r.Symbol, Kind: r.Kind, Level: r.Level, Created: r.Created, Status: statusNames[st]}
	if st == StatusFired {
		out.FiredPrice = math.Float64frombits(r.firedPrice.Load())
		out.FiredAt = r.firedAt.Load()
	}
	out.LastPrice, _ = s.Eng.LastPrice(r.SymID)
	return out
}

var errFull = errors.New("capacity exceeded")

func (s *Server) userID(name string) (uint32, bool) {
	id := s.Users.Intern(name)
	return id, id < alerts.MaxUsers
}

func (s *Server) add(user, symbol string, kind engine.Kind, level float64) (*RuleInfo, error) {
	uid, ok := s.userID(user)
	if !ok {
		return nil, errFull
	}
	sid := s.Syms.Intern(symbol)
	if sid >= engine.MaxSymbols {
		return nil, errFull
	}
	r := &RuleInfo{
		ID:      s.Store.NextID(),
		User:    user,
		UserID:  uid,
		Symbol:  symbol,
		SymID:   sid,
		Kind:    kind.String(),
		Level:   level,
		Created: time.Now().UnixNano(),
	}
	// Store before engine so an immediate fire can find the rule.
	if !s.Store.Put(r) {
		return nil, errFull
	}
	s.Eng.AddRule(engine.Rule{ID: r.ID, User: r.UserID, Sym: r.SymID, Kind: kind, Level: level})
	return r, nil
}

func httpErr(w http.ResponseWriter, code int, msg string) {
	http.Error(w, msg, code)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) createRule(w http.ResponseWriter, r *http.Request) {
	var req ruleReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	req.Symbol = strings.ToUpper(strings.TrimSpace(req.Symbol))
	kind, ok := engine.ParseKind(req.Kind)
	if !ok || req.User == "" || req.Symbol == "" || math.IsNaN(req.Level) || math.IsInf(req.Level, 0) {
		httpErr(w, 400, "need user, symbol, kind (above|below), finite level")
		return
	}
	ri, err := s.add(req.User, req.Symbol, kind, req.Level)
	if err != nil {
		httpErr(w, 503, err.Error())
		return
	}
	writeJSON(w, s.resp(ri))
}

type bulkReq struct {
	User    string   `json:"user"`
	Count   int      `json:"count"`
	Symbols []string `json:"symbols"`
	Spread  float64  `json:"spread"` // fractional distance from last price, e.g. 0.01
}

// bulkRules creates random above/below rules around current prices, for load demos.
func (s *Server) bulkRules(w http.ResponseWriter, r *http.Request) {
	var req bulkReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	if req.User == "" || req.Count <= 0 || req.Count > 10_000_000 {
		httpErr(w, 400, "need user and 0 < count <= 1e7")
		return
	}
	if req.Spread <= 0 {
		req.Spread = 0.01
	}
	syms := req.Symbols
	if len(syms) == 0 {
		syms = s.Syms.Names()
	}
	if len(syms) == 0 {
		httpErr(w, 400, "no symbols known yet")
		return
	}
	start := time.Now()
	created := 0
	for i := range req.Count {
		sym := syms[rand.IntN(len(syms))]
		last, ok := s.Eng.LastPrice(s.Syms.Intern(sym))
		if !ok {
			continue
		}
		d := rand.Float64() * req.Spread
		kind, level := engine.Above, last*(1+d)
		if i&1 == 1 {
			kind, level = engine.Below, last*(1-d)
		}
		if _, err := s.add(req.User, sym, kind, level); err != nil {
			break
		}
		created++
	}
	writeJSON(w, map[string]any{"created": created, "took_ms": time.Since(start).Milliseconds()})
}

func (s *Server) listRules(w http.ResponseWriter, r *http.Request) {
	uid, ok := s.Users.Get(r.URL.Query().Get("user"))
	if !ok {
		writeJSON(w, []ruleResp{})
		return
	}
	limit := 500
	if l, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && l > 0 {
		limit = l
	}
	rules := s.Store.UserRules(uid, limit)
	out := make([]ruleResp, len(rules))
	for i, ri := range rules {
		out[i] = s.resp(ri)
	}
	writeJSON(w, out)
}

func (s *Server) deleteRule(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	ri := s.Store.Get(id)
	if err != nil || ri == nil {
		httpErr(w, 404, "no such rule")
		return
	}
	if r.URL.Query().Get("user") != ri.User {
		httpErr(w, 404, "no such rule")
		return
	}
	if s.Eng.RemoveRule(ri.SymID, id) {
		ri.status.Store(StatusDeleted)
	}
	writeJSON(w, s.resp(ri))
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	es := s.Eng.Stats()
	var fs struct {
		Msgs, Bytes, Bad, Connects uint64
	}
	for _, f := range s.Feeds {
		fs.Msgs += f.Stats.Msgs.Load()
		fs.Bytes += f.Stats.Bytes.Load()
		fs.Bad += f.Stats.Bad.Load()
		fs.Connects += f.Stats.Connects.Load()
	}
	writeJSON(w, map[string]any{
		"engine":          es,
		"feed":            fs,
		"rates":           s.rate.Load(),
		"symbols":         s.Syms.Len(),
		"users":           s.Users.Len(),
		"rules_total":     s.Store.Count(),
		"fire_latency":    s.FireLatency.Summary(),
		"deliver_latency": s.DeliverLatency.Summary(),
	})
}

func (s *Server) symbols(w http.ResponseWriter, r *http.Request) {
	names := s.Syms.Names()
	type sp struct {
		Symbol string  `json:"symbol"`
		Price  float64 `json:"price"`
	}
	q := strings.ToUpper(r.URL.Query().Get("q"))
	out := make([]sp, 0, 50)
	for i, n := range names {
		if q != "" && !strings.Contains(n, q) {
			continue
		}
		p, ok := s.Eng.LastPrice(uint32(i))
		if !ok {
			continue
		}
		out = append(out, sp{n, p})
		if len(out) == 50 {
			break
		}
	}
	writeJSON(w, out)
}

func (s *Server) ws(w http.ResponseWriter, r *http.Request) {
	user := r.URL.Query().Get("user")
	if user == "" {
		httpErr(w, 400, "need user")
		return
	}
	since, _ := strconv.ParseUint(r.URL.Query().Get("since"), 10, 64)
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer c.CloseNow()
	ctx := c.CloseRead(r.Context())

	uid, ok := s.userID(user)
	if !ok {
		c.Close(websocket.StatusTryAgainLater, errFull.Error())
		return
	}
	sub := s.Hub.Subscribe(uid, since)
	defer sub.Close()

	var (
		evs []alerts.Event
		buf []byte
	)
	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.C:
		}
		var lost uint64
		evs, lost = sub.Next(evs[:0])
		for len(evs) > 0 {
			n := min(len(evs), 512)
			buf = s.appendBatch(buf[:0], evs[:n], lost)
			lost = 0
			wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := c.Write(wctx, websocket.MessageText, buf)
			cancel()
			if err != nil {
				return
			}
			now := time.Now().UnixNano()
			for i := range evs[:n] {
				s.DeliverLatency.Record(now - evs[i].Recv)
			}
			evs = evs[n:]
		}
	}
}

func (s *Server) appendBatch(b []byte, evs []alerts.Event, lost uint64) []byte {
	b = append(b, `{"lost":`...)
	b = strconv.AppendUint(b, lost, 10)
	b = append(b, `,"alerts":[`...)
	for i := range evs {
		e := &evs[i]
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, `{"seq":`...)
		b = strconv.AppendUint(b, e.Seq, 10)
		b = append(b, `,"rule":`...)
		b = strconv.AppendUint(b, e.Rule.ID, 10)
		b = append(b, `,"symbol":`...)
		b = strconv.AppendQuote(b, s.Syms.Name(e.Rule.Sym))
		b = append(b, `,"kind":"`...)
		b = append(b, e.Rule.Kind.String()...)
		b = append(b, `","level":`...)
		b = strconv.AppendFloat(b, e.Rule.Level, 'f', -1, 64)
		b = append(b, `,"price":`...)
		b = strconv.AppendFloat(b, e.Price, 'f', -1, 64)
		b = append(b, `,"ts":`...)
		b = strconv.AppendInt(b, e.TS, 10)
		b = append(b, `,"fired":`...)
		b = strconv.AppendInt(b, e.Fired, 10)
		b = append(b, `,"fire_latency_ns":`...)
		b = strconv.AppendInt(b, e.Fired-e.Recv, 10)
		b = append(b, '}')
	}
	return append(b, "]}"...)
}
