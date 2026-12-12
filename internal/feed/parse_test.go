package feed

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
)

var sample = []byte(`{"event":"price","symbol":"AAPL","currency":"USD","exchange":"NASDAQ","mic_code":"XNAS","type":"Common Stock","timestamp":1592249566,"price":342.0,"day_volume":12345}`)

func TestParsePrice(t *testing.T) {
	var p Price
	if !ParsePrice(sample, &p) || string(p.Sym) != "AAPL" || p.Price != 342 || p.TS != 1592249566 {
		t.Fatalf("%+v", p)
	}
	if !ParsePrice([]byte(`{"symbol": "BTC/USD", "price": "101234.5"}`), &p) || string(p.Sym) != "BTC/USD" || p.Price != 101234.5 || p.TS != 0 {
		t.Fatalf("%+v", p)
	}
	if ParsePrice([]byte(`{"event":"heartbeat","status":"ok"}`), &p) {
		t.Fatal("heartbeat parsed as price")
	}
	if ParsePrice([]byte(`{"event":"subscribe-status","status":"ok","success":[{"symbol":"AAPL"}]}`), &p) {
		t.Fatal("status parsed as price")
	}
}

func TestParsePriceEdges(t *testing.T) {
	good := []struct {
		in    string
		sym   string
		price float64
		ts    int64
	}{
		{" \n{ \"price\" : -123.45 ,\t\"symbol\" : \"EUR/USD\" , \"timestamp\" : 1700000000 }\n", "EUR/USD", -123.45, 1700000000},
		{`{"meta":{"price":1,"symbol":"X","n":[1,{"a":"}]"}]},"symbol":"AAPL","price":"1.5"}`, "AAPL", 1.5, 0},
		{`{"note":"say \"price\": 9","symbol":"A\\","price":2}`, `A\\`, 2, 0},
		{`{"event":"price","symbol":"A","price":3,"timestamp":5,"tail":`, "A", 3, 5},
		{`{"symbol":"A","price":1e2}`, "A", 100, 0},
	}
	for _, c := range good {
		var p Price
		if !ParsePrice([]byte(c.in), &p) || string(p.Sym) != c.sym || p.Price != c.price || p.TS != c.ts {
			t.Errorf("ParsePrice(%q) = %+v", c.in, p)
		}
	}
	bad := []string{
		``, `[]`, `{}`, `{"symbol":"A"}`, `{"price":1}`, `{"symbol":"A","price":"x"}`,
		`{"symbol":"A","price":`, `{"symbol":"A","price":1`, `{"symbol":"A`, `{"symbol":"A","pr`,
		`{"event":"heartbeat","symbol":"A","price":1}`, `{"symbol":"A","event":"pricex","price":1}`,
		`{symbol:"A","price":1}`, `{"symbol" "A","price":1}`, `{"x":{"a":1,"symbol":"A","price":1}`,
	}
	for _, s := range bad {
		var p Price
		if ParsePrice([]byte(s), &p) {
			t.Errorf("ParsePrice(%q) accepted: %+v", s, p)
		}
	}
}

func FuzzParsePrice(f *testing.F) {
	f.Add(string(sample))
	f.Add(`{"symbol": "BTC/USD", "price": "101234.5"}`)
	f.Add(`{"event":"subscribe-status","status":"ok","success":[{"symbol":"AAPL"}]}`)
	f.Add(`{"meta":{"price":1},"symbol":"A\"B","price":"1.5","timestamp":-3}`)
	f.Fuzz(func(t *testing.T, s string) {
		var p Price
		ok := ParsePrice([]byte(s), &p)
		if !json.Valid([]byte(s)) {
			return
		}
		var m map[string]json.RawMessage
		if json.Unmarshal([]byte(s), &m) != nil || hasDupKeys(s) {
			return
		}
		want := expectPrice(m)
		if ok != want.ok {
			t.Fatalf("ParsePrice(%q) ok=%v, want %v", s, ok, want.ok)
		}
		if ok && (!bytes.Equal(p.Sym, want.sym) || p.Price != want.price || p.TS != want.ts) {
			t.Fatalf("ParsePrice(%q) = %+v, want %+v", s, p, want)
		}
	})
}

type expected struct {
	ok    bool
	sym   []byte
	price float64
	ts    int64
}

func expectPrice(m map[string]json.RawMessage) expected {
	if ev, ok := m["event"]; ok && string(unquote(bytes.TrimSpace(ev))) != "price" {
		return expected{}
	}
	sym, ok1 := m["symbol"]
	pr, ok2 := m["price"]
	if !ok1 || !ok2 {
		return expected{}
	}
	f, err := strconv.ParseFloat(string(unquote(bytes.TrimSpace(pr))), 64)
	if err != nil {
		return expected{}
	}
	e := expected{ok: true, sym: unquote(bytes.TrimSpace(sym)), price: f}
	if ts, ok := m["timestamp"]; ok {
		v := string(unquote(bytes.TrimSpace(ts)))
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && len(strings.TrimPrefix(v, "-")) <= 18 && !strings.HasPrefix(v, "+") {
			e.ts = n
		}
	}
	return e
}

// hasDupKeys reports duplicate top-level keys, where encoding/json keeps the last and ParsePrice may differ.
func hasDupKeys(s string) bool {
	d := json.NewDecoder(strings.NewReader(s))
	if _, err := d.Token(); err != nil {
		return true
	}
	seen := map[string]bool{}
	for d.More() {
		k, err := d.Token()
		if err != nil {
			return true
		}
		ks, _ := k.(string)
		if seen[ks] {
			return true
		}
		seen[ks] = true
		var skip json.RawMessage
		if d.Decode(&skip) != nil {
			return true
		}
	}
	return false
}

func BenchmarkParsePrice(b *testing.B) {
	var p Price
	b.ReportAllocs()
	b.SetBytes(int64(len(sample)))
	for b.Loop() {
		ParsePrice(sample, &p)
	}
}
