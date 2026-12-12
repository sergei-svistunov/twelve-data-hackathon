package feed

import (
	"bufio"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"github.com/gobwas/ws"
)

// Sim is a WebSocket server emitting Twelve-Data-style price events as a random walk.
type Sim struct {
	Symbols []string
	Rate    int // messages/sec per connection; 0 = as fast as possible
	Vol     float64
}

func SimSymbols(n int) []string {
	base := []string{"AAPL", "MSFT", "NVDA", "TSLA", "AMZN", "GOOG", "META", "BTC/USD", "ETH/USD", "EUR/USD"}
	out := make([]string, 0, n)
	for i := range n {
		if i < len(base) {
			out = append(out, base[i])
		} else {
			out = append(out, "SYM"+strconv.Itoa(i))
		}
	}
	return out
}

func (s *Sim) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, _, _, err := ws.UpgradeHTTP(r, w)
	if err != nil {
		return
	}
	defer conn.Close()
	go func() {
		// Drain client frames (subscribe/heartbeat); exit when the client goes away.
		rd := bufio.NewReader(conn)
		var buf []byte
		for {
			_, _, p, err := readFrame(rd, buf)
			if err != nil {
				conn.Close()
				return
			}
			buf = p[:0]
		}
	}()

	rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 7))
	prices := make([]float64, len(s.Symbols))
	for i := range prices {
		prices[i] = 50 + rng.Float64()*200
	}
	vol := s.Vol
	if vol == 0 {
		vol = 0.001
	}
	bw := bufio.NewWriterSize(conn, 256<<10)
	var payload, hdr []byte
	perTick := 0
	var tick <-chan time.Time
	if s.Rate > 0 {
		t := time.NewTicker(time.Millisecond)
		defer t.Stop()
		tick = t.C
		perTick = max(1, s.Rate/1000)
	}
	for {
		n := 1024
		if tick != nil {
			<-tick
			n = perTick
		}
		for range n {
			i := rng.IntN(len(prices))
			prices[i] *= 1 + rng.NormFloat64()*vol
			payload = appendPrice(payload[:0], s.Symbols[i], prices[i], time.Now().Unix())
			hdr = appendHeader(hdr[:0], len(payload))
			bw.Write(hdr)
			bw.Write(payload)
		}
		if bw.Flush() != nil {
			return
		}
	}
}

func appendPrice(b []byte, sym string, price float64, ts int64) []byte {
	b = append(b, `{"event":"price","symbol":"`...)
	b = append(b, sym...)
	b = append(b, `","currency":"USD","exchange":"SIM","type":"Common Stock","timestamp":`...)
	b = strconv.AppendInt(b, ts, 10)
	b = append(b, `,"price":`...)
	b = strconv.AppendFloat(b, price, 'f', 4, 64)
	b = append(b, '}')
	return b
}

// appendHeader writes an unmasked server text frame header.
func appendHeader(b []byte, n int) []byte {
	b = append(b, 0x81)
	switch {
	case n < 126:
		b = append(b, byte(n))
	case n < 1<<16:
		b = append(b, 126, byte(n>>8), byte(n))
	default:
		b = append(b, 127, 0, 0, 0, 0, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	}
	return b
}
