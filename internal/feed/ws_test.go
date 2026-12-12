package feed

import (
	"bufio"
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"events/internal/engine"
	"events/internal/symbols"
)

func TestClientAgainstSim(t *testing.T) {
	srv := httptest.NewServer(&Sim{Symbols: SimSymbols(100)})
	defer srv.Close()

	e := engine.New(4, func(*engine.Alert) {})
	e.Start()
	defer e.Stop()
	syms := symbols.NewSymbols()
	c := NewClient(Config{URL: "ws" + strings.TrimPrefix(srv.URL, "http"), Subscribe: []string{`{"action":"subscribe"}`}}, e, syms)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx); close(done) }()

	deadline := time.Now().Add(3 * time.Second)
	for e.Stats().Ticks < 100000 {
		if time.Now().After(deadline) {
			t.Fatalf("ticks=%d msgs=%d bad=%d", e.Stats().Ticks, c.Stats.Msgs.Load(), c.Stats.Bad.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if c.Stats.Bad.Load() != 0 || syms.Len() != 100 {
		t.Fatalf("bad=%d syms=%d", c.Stats.Bad.Load(), syms.Len())
	}
	if _, ok := e.LastPrice(0); !ok {
		t.Fatal("no last price")
	}
}

func TestNextObject(t *testing.T) {
	data := []byte(`[{"a":"}{"},{"b":{"c":1}}]` + "\n" + `{"d":2}`)
	var got []string
	for off := 0; ; {
		obj, next := nextObject(data, off)
		if obj == nil {
			break
		}
		got = append(got, string(obj))
		off = next
	}
	if strings.Join(got, "|") != `{"a":"}{"}|{"b":{"c":1}}|{"d":2}` {
		t.Fatal(got)
	}
}

func BenchmarkReadFrameParse(b *testing.B) {
	var stream []byte
	for i := range 1000 {
		p := appendPrice(nil, "SYM"+string(rune('A'+i%26)), 123.4567, 1700000000)
		stream = append(stream, appendHeader(nil, len(p))...)
		stream = append(stream, p...)
	}
	r := bytes.NewReader(stream)
	rd := bufio.NewReaderSize(r, 1<<20)
	var buf []byte
	var p Price
	b.ReportAllocs()
	for b.Loop() {
		_, _, payload, err := readFrame(rd, buf)
		if err != nil {
			r.Reset(stream)
			rd.Reset(r)
			continue
		}
		buf = payload[:0]
		obj, _ := nextObject(payload, 0)
		ParsePrice(obj, &p)
	}
}
