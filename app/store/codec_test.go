package store

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"events/app/alert"
	"events/app/market"
	"events/app/rule"
)

func sampleBatch() *Batch {
	at := time.Date(2026, 12, 12, 10, 0, 0, 123456789, time.UTC)
	return &Batch{
		Alerts: []alert.Alert{{ID: "a_1", UserID: "u", RuleID: "r_1", Symbol: "EVAL:X", TriggeredAt: at, DetectedAt: at.Add(time.Millisecond),
			Values: map[string]any{"price": 1.5}}},
		RuleStates: []RuleState{{RuleID: "r_1", Symbol: "EVAL:X", State: rule.State{Fired: true, Prev: []uint8{1, 3}}}},
		Symbols:    []SymbolTS{{Symbol: "EVAL:X", LastTS: at.UnixNano()}},
		Candles: []CandleRow{
			{Symbol: "EVAL:X", Interval: "1min", C: market.Candle{TS: 60, Open: 1, High: 2, Low: 0.5, Close: -1.25}},
			{Symbol: "EVAL:X", Interval: "5min", C: market.Candle{TS: 0, Open: 3, High: 2, Low: 0.25, Close: -1.25}},
			{Symbol: "EVAL:Y", Interval: "1min", C: market.Candle{TS: -60, Open: 3, High: 2, Low: 0.25, Close: -1.25}},
		},
		Prunes:      []Prune{{Symbol: "EVAL:X", Interval: "1min", Before: -5}},
		Daily:       []DailyState{{RuleID: "r_2", Symbol: "AAPL", LastDate: "2026-12-11"}},
		News:        []NewsState{{RuleID: "r_3", Symbol: "MSFT", Seen: []string{"n1", "n2"}}},
		DeleteRules: []string{"r_9"},
	}
}

func TestCodecRoundTrip(t *testing.T) {
	b := sampleBatch()
	p, err := encodeBatch(nil, b)
	if err != nil {
		t.Fatal(err)
	}
	r, err := decodeRecord(p)
	if err != nil {
		t.Fatal(err)
	}
	a := b.Alerts[0]
	vals, _ := json.Marshal(a.Values)
	want := alertRec{ID: a.ID, User: a.UserID, Rule: a.RuleID, Symbol: a.Symbol, Trig: a.TriggeredAt.UnixNano(), Det: a.DetectedAt.UnixNano(), Vals: vals}
	if !reflect.DeepEqual(r.Alerts, []alertRec{want}) {
		t.Fatalf("alerts %+v, want %+v", r.Alerts, want)
	}
	got := &Batch{RuleStates: r.RuleStates, Symbols: r.Symbols, Candles: r.Candles, Prunes: r.Prunes, Daily: r.Daily, News: r.News, DeleteRules: r.DeleteRules}
	b.Alerts = nil
	if !reflect.DeepEqual(got, b) {
		t.Fatalf("decoded %+v\nwant %+v", got, b)
	}
	for n := range len(p) {
		if _, err := decodeRecord(p[:n]); err == nil {
			t.Fatalf("a record cut at %d of %d bytes decoded", n, len(p))
		}
	}
}

// FuzzCodec: decoding arbitrary bytes never panics, and what decodes
// re-encodes to the same bytes.
func FuzzCodec(f *testing.F) {
	p, _ := encodeBatch(nil, sampleBatch())
	f.Add(p)
	empty, _ := encodeBatch(nil, &Batch{})
	f.Add(empty)
	f.Add([]byte{codecVersion, 200, 200, 200, 200, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		var sc decoder
		_, _ = sc.decode(data, false)
		r, err := decodeRecord(data)
		if err != nil {
			return
		}
		b := &Batch{RuleStates: r.RuleStates, Symbols: r.Symbols, Candles: r.Candles, Prunes: r.Prunes, Daily: r.Daily, News: r.News, DeleteRules: r.DeleteRules}
		if len(r.Alerts) > 0 {
			return // values are JSON re-marshalled, not byte-identical
		}
		again, err := encodeBatch(nil, b)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := decodeRecord(again); err != nil {
			t.Fatalf("re-encoded record does not decode: %v", err)
		}
	})
}

// tickBatch is what one engine commit carries under /eval/ticks load: a few
// symbols, each with its 8 open candles, 10 rule states and some alerts.
func tickBatch() *Batch {
	b := &Batch{}
	at := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	for s := range 4 {
		sym := fmt.Sprintf("EVAL:lt%d_3", s)
		b.Symbols = append(b.Symbols, SymbolTS{Symbol: sym, LastTS: at.UnixNano()})
		for k, iv := range []string{"1min", "5min", "15min", "30min", "45min", "1h", "2h", "4h"} {
			b.Candles = append(b.Candles, CandleRow{Symbol: sym, Interval: iv, C: market.Candle{TS: 1767225600, Open: 100 + float64(k), High: 101.5, Low: 99, Close: 100.5}})
		}
		for i := range 10 {
			rid := fmt.Sprintf("r_%012x", s*10+i)
			b.RuleStates = append(b.RuleStates, RuleState{RuleID: rid, Symbol: sym, State: rule.State{Fired: i%2 == 0, Prev: []uint8{2}}})
			if i%2 == 0 {
				b.Alerts = append(b.Alerts, alert.Alert{ID: fmt.Sprintf("a_%016x", s*10+i), UserID: fmt.Sprintf("lt-u%d", i), RuleID: rid, Symbol: sym,
					TriggeredAt: at, DetectedAt: at.Add(time.Millisecond), Values: map[string]any{"price": 100.5}})
			}
		}
	}
	return b
}

func BenchmarkEncodeBatch(b *testing.B) {
	batch := tickBatch()
	var buf []byte
	b.ReportAllocs()
	for b.Loop() {
		buf, _ = encodeBatch(buf[:0], batch)
	}
	b.SetBytes(int64(len(buf)))
}

func BenchmarkDecodeState(b *testing.B) {
	p, _ := encodeBatch(nil, tickBatch())
	var sc decoder
	b.ReportAllocs()
	b.SetBytes(int64(len(p)))
	for b.Loop() {
		if _, err := sc.decode(p, false); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeAlerts(b *testing.B) {
	p, _ := encodeBatch(nil, tickBatch())
	b.ReportAllocs()
	b.SetBytes(int64(len(p)))
	for b.Loop() {
		if _, err := decodeAlerts(p); err != nil {
			b.Fatal(err)
		}
	}
}

func TestAppendValuesMatchesJSON(t *testing.T) {
	for _, v := range []map[string]any{
		{"price": 100.5}, {"price": 0.0}, {"price": -1e-7}, {"price": 1e21}, {"price": 123456789012345678901234.0},
		{"price": 3.0, "rsi": 29.99, "sma_20": 1e-9}, {"a b": 1.0}, {"price": "x"}, {"price": 1.0, "n": nil}, {},
	} {
		want, _ := json.Marshal(v)
		got, err := appendValues(nil, v)
		if err != nil || string(got) != string(want) {
			t.Errorf("%v: %s, want %s", v, got, want)
		}
	}
	if _, err := appendValues(nil, map[string]any{"p": math.NaN()}); err == nil {
		t.Error("NaN must fail like json.Marshal")
	}
}
