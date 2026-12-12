package feed

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// SimBase is the price a simulated symbol oscillates around.
func SimBase(sym string) float64 {
	h := fnv.New32a()
	h.Write([]byte(sym))
	return 50 + float64(h.Sum32()%2000)/10
}

// Walk is a mean-reverting random walk over a set of symbols.
type Walk struct {
	rng *rand.Rand
	dev []float64
	vol float64
}

func NewWalk(n int, vol float64, seed uint64) *Walk {
	return &Walk{rng: rand.New(rand.NewPCG(seed, 7)), dev: make([]float64, n), vol: vol}
}

// Next moves a random symbol and returns its index and relative deviation from its base.
func (w *Walk) Next(n int) (int, float64) {
	i := w.rng.IntN(n)
	w.dev[i] = 0.98*w.dev[i] + w.rng.NormFloat64()*w.vol
	return i, w.dev[i]
}

// Sim is a WebSocket server speaking the Twelve Data price protocol: it
// answers subscribe/unsubscribe with subscribe-status, accepts at most
// MaxSymbols subscriptions (the rest are reported in fails) and streams price
// events for subscribed symbols at Rate messages per second. Timestamps are in
// milliseconds so receivers can measure latency.
type Sim struct {
	Rate       int
	MaxSymbols int
	Vol        float64
	// Storm, when set, alternates between 99 and 101 every StormEvery.
	Storm      string
	StormEvery time.Duration

	mu   sync.Mutex
	subs []string
	set  map[string]bool
}

type simReq struct {
	Action string `json:"action"`
	Params struct {
		Symbols string `json:"symbols"`
	} `json:"params"`
}

func (s *Sim) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	go func() {
		defer cancel()
		for {
			_, msg, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var req simReq
			if json.Unmarshal(msg, &req) != nil {
				continue
			}
			if out := s.control(&req); out != nil {
				_ = conn.Write(ctx, websocket.MessageText, out)
			}
		}
	}()
	s.stream(ctx, conn)
}

func (s *Sim) control(req *simReq) []byte {
	if req.Action == "heartbeat" {
		return []byte(`{"event":"heartbeat","status":"ok"}`)
	}
	syms := strings.Split(req.Params.Symbols, ",")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.set == nil {
		s.set = map[string]bool{}
	}
	switch req.Action {
	case "subscribe":
		var ok, fails []map[string]string
		for _, sym := range syms {
			switch {
			case sym == "":
			case s.set[sym]:
				ok = append(ok, map[string]string{"symbol": sym})
			case s.MaxSymbols > 0 && len(s.set) >= s.MaxSymbols:
				fails = append(fails, map[string]string{"symbol": sym})
			default:
				s.set[sym] = true
				ok = append(ok, map[string]string{"symbol": sym})
			}
		}
		s.rebuild()
		out, _ := json.Marshal(map[string]any{"event": "subscribe-status", "status": "ok", "success": ok, "fails": fails})
		return out
	case "unsubscribe":
		for _, sym := range syms {
			delete(s.set, sym)
		}
		s.rebuild()
		return []byte(`{"event":"unsubscribe-status","status":"ok"}`)
	}
	return nil
}

func (s *Sim) rebuild() {
	subs := make([]string, 0, len(s.set))
	for sym := range s.set {
		subs = append(subs, sym)
	}
	s.subs = subs
}

func (s *Sim) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subs
}

func (s *Sim) stream(ctx context.Context, conn *websocket.Conn) {
	vol := s.Vol
	if vol == 0 {
		vol = 0.0005
	}
	walk := NewWalk(0, vol, uint64(time.Now().UnixNano()))
	devs := map[string]int{}
	t := time.NewTicker(time.Millisecond)
	defer t.Stop()
	start := time.Now()
	sent := 0
	storm, stormUp := time.Time{}, false
	var buf []byte
	// A write with a cancelable ctx registers a cancel hook per message.
	defer context.AfterFunc(ctx, func() { _ = conn.CloseNow() })()
	bg := context.Background()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			if s.Storm != "" && s.StormEvery > 0 && now.Sub(storm) >= s.StormEvery && s.subscribed(s.Storm) {
				storm, stormUp = now, !stormUp
				p := 99.0
				if stormUp {
					p = 101
				}
				buf = AppendSimPrice(buf[:0], s.Storm, p, time.Now().UnixMilli())
				if conn.Write(bg, websocket.MessageText, buf) != nil {
					return
				}
			}
			subs := s.snapshot()
			if len(subs) == 0 {
				continue
			}
			due := int(float64(s.Rate) * now.Sub(start).Seconds())
			for ; sent < due; sent++ {
				sym := subs[walk.rng.IntN(len(subs))]
				k, ok := devs[sym]
				if !ok {
					k = len(walk.dev)
					devs[sym] = k
					walk.dev = append(walk.dev, 0)
				}
				walk.dev[k] = 0.98*walk.dev[k] + walk.rng.NormFloat64()*walk.vol
				buf = AppendSimPrice(buf[:0], sym, SimBase(sym)*(1+walk.dev[k]), time.Now().UnixMilli())
				if conn.Write(bg, websocket.MessageText, buf) != nil {
					return
				}
			}
		}
	}
}

func (s *Sim) subscribed(sym string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.set[sym]
}

func AppendSimPrice(b []byte, sym string, price float64, tsMillis int64) []byte {
	b = append(b, `{"event":"price","symbol":"`...)
	b = append(b, sym...)
	b = append(b, `","currency":"USD","exchange":"SIM","type":"Common Stock","timestamp":`...)
	b = strconv.AppendInt(b, tsMillis, 10)
	b = append(b, `,"price":`...)
	b = strconv.AppendFloat(b, price, 'f', 4, 64)
	return append(b, '}')
}
