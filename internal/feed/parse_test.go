package feed

import "testing"

var sample = []byte(`{"event":"price","symbol":"AAPL","currency":"USD","exchange":"NASDAQ","mic_code":"XNAS","type":"Common Stock","timestamp":1592249566,"price":342.0,"day_volume":12345}`)

func TestParsePrice(t *testing.T) {
	var p Price
	if !ParsePrice(sample, &p) || string(p.Sym) != "AAPL" || p.Price != 342 || p.TS != 1592249566 {
		t.Fatalf("%+v", p)
	}
	if !ParsePrice([]byte(`{"symbol": "BTC/USD", "price": "101234.5"}`), &p) || string(p.Sym) != "BTC/USD" || p.Price != 101234.5 {
		t.Fatalf("%+v", p)
	}
	if ParsePrice([]byte(`{"event":"heartbeat","status":"ok"}`), &p) {
		t.Fatal("heartbeat parsed as price")
	}
	if ParsePrice([]byte(`{"event":"subscribe-status","status":"ok","success":[{"symbol":"AAPL"}]}`), &p) {
		t.Fatal("status parsed as price")
	}
}

func BenchmarkParsePrice(b *testing.B) {
	var p Price
	b.ReportAllocs()
	b.SetBytes(int64(len(sample)))
	for b.Loop() {
		ParsePrice(sample, &p)
	}
}
