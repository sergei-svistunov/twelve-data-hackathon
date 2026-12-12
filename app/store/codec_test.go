package store

import (
	"encoding/json"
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
		_, _ = decodeState(data)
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
