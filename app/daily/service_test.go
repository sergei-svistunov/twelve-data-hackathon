package daily

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"events/app/datasource/twelvedata"
	"events/app/rule"
)

// recorded serves real Twelve Data daily series recorded on 2026-12-12 (testdata/*_1day.json, outputsize 400).
type recorded struct{ t *testing.T }

func (d recorded) TimeSeries(_ context.Context, symbol, _ string, outputsize int) ([]twelvedata.Candle, error) {
	raw, err := os.ReadFile("testdata/" + strings.ReplaceAll(symbol, "/", "_") + "_1day.json")
	if err != nil {
		return nil, err
	}
	var doc struct {
		Values []struct{ Datetime, Close string } `json:"values"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	out := make([]twelvedata.Candle, 0, len(doc.Values))
	for _, v := range doc.Values {
		c, err := strconv.ParseFloat(v.Close, 64)
		if err != nil {
			return nil, err
		}
		out = append(out, twelvedata.Candle{Date: v.Datetime, Close: c})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Date < out[j].Date })
	if len(out) > outputsize {
		out = out[len(out)-outputsize:]
	}
	return out, nil
}

func (d recorded) Indicator(context.Context, string, twelvedata.IndicatorSpec, int) ([]twelvedata.Point, error) {
	d.t.Fatal("rsi and sma must be computed locally, without an API call")
	return nil, errors.New("unexpected")
}

func (d recorded) Fundamental(context.Context, string, string) (any, error) {
	return nil, errors.New("unexpected")
}

// TestLocalIndicatorsMatchTheAPI compares rsi(14) and sma(20) computed from the daily closes with the
// API's own values for the same days (the public eval fixtures).
func TestLocalIndicatorsMatchTheAPI(t *testing.T) {
	raw, err := os.ReadFile("../backtest/testdata/public_candles.json")
	if err != nil {
		t.Fatal(err)
	}
	var fx struct {
		Candles map[string][]struct {
			Date  string  `json:"date"`
			RSI14 float64 `json:"rsi_14"`
			SMA20 float64 `json:"sma_20"`
		} `json:"candles"`
	}
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatal(err)
	}
	r, err := rule.Parse([]byte(`{"symbols":["X"],"condition":{"all":[
		{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"gt","right":{"value":0}},
		{"left":{"indicator":{"name":"sma","interval":"1day","time_period":20}},"op":"gt","right":{"value":0}}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	rsiKey, smaKey := r.Indicators[0].Key, r.Indicators[1].Key
	svc := NewService(recorded{t}, func() time.Time { return time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC) })
	const tolerance = 0.001 // percent
	for _, sym := range []string{"AAPL", "BTC/USD", "EUR/USD"} {
		snap, err := svc.Snapshot(context.Background(), sym, []Pending{{Rule: r, Last: "2026-09-30"}})
		if err != nil {
			t.Fatal(err)
		}
		if snap.Latest != "2026-12-11" {
			t.Fatalf("%s: latest closed %s, want 2026-12-11 (today's candle is open)", sym, snap.Latest)
		}
		byDate := map[string]map[string]float64{}
		for _, d := range snap.Days {
			byDate[d.Date] = d.Indicators
		}
		checked := 0
		for _, want := range fx.Candles[sym] {
			got, ok := byDate[want.Date]
			if !ok {
				t.Fatalf("%s: no day %s in the snapshot", sym, want.Date)
			}
			for key, api := range map[string]float64{rsiKey: want.RSI14, smaKey: want.SMA20} {
				if dev := 100 * math.Abs(got[key]-api) / math.Abs(api); dev > tolerance {
					t.Errorf("%s %s %s: local %v, API %v (%.5f%%)", sym, want.Date, key, got[key], api, dev)
				}
			}
			checked++
		}
		if checked < 30 {
			t.Fatalf("%s: only %d days checked", sym, checked)
		}
	}
}

func TestLocalOnlyForKnownParams(t *testing.T) {
	for body, want := range map[string]bool{
		`{"name":"rsi","interval":"1day","time_period":14}`:                   true,
		`{"name":"macd","interval":"1day"}`:                                   true,
		`{"name":"bbands","interval":"1day","output":"upper_band","sd":2.5}`:  true,
		`{"name":"bbands","interval":"1day","ma_type":1}`:                     false,
		`{"name":"rsi","interval":"1week","time_period":14}`:                  false,
		`{"name":"willr","interval":"1day","time_period":14}`:                 false,
		`{"name":"macd","interval":"1day","fast_period":30,"slow_period":20}`: false,
	} {
		r, err := rule.Parse([]byte(`{"symbols":["X"],"condition":{"left":{"indicator":` + body + `},"op":"gt","right":{"value":0}}}`))
		if err != nil {
			t.Fatal(err)
		}
		if got := local(r.Indicators[0]); got != want {
			t.Errorf("local(%s) = %v, want %v", body, got, want)
		}
	}
}
