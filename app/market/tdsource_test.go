package market

import (
	"context"
	"errors"
	"testing"
	"time"

	"events/app/datasource/twelvedata"
)

type fakeSeries struct {
	rows     []twelvedata.Candle
	err      error
	interval string
	size     int
}

func (f *fakeSeries) RecentUTC(_ context.Context, _, interval string, n int) ([]twelvedata.Candle, error) {
	f.interval, f.size = interval, n
	return f.rows, f.err
}

var series = []twelvedata.Candle{
	{Date: "2026-12-12 14:55:00", Open: 1, High: 1.5, Low: 0.5, Close: 1.2},
	{Date: "2026-12-12 15:00:00", Open: 2, High: 2.5, Low: 1.5, Close: 2.2},
	{Date: "2026-12-12 15:05:00", Open: 3, High: 3.5, Low: 2.5, Close: 3.2},
	{Date: "2026-12-12 15:10:00", Open: 4, High: 4.5, Low: 3.5, Close: 4.2},
}

func sourceAt(f *fakeSeries, now string) *TDSource {
	s := NewTDSource(f)
	at, _ := time.Parse(time.RFC3339, now)
	s.Now = func() time.Time { return at }
	return s
}

func TestTDSourceDropsInProgressCandle(t *testing.T) {
	f := &fakeSeries{rows: series}
	got, err := sourceAt(f, "2026-12-12T15:12:30Z").Candles(context.Background(), "BTC/USD", "5min", 3)
	if err != nil {
		t.Fatal(err)
	}
	want := []float64{1.2, 2.2, 3.2}
	if len(got) != 3 {
		t.Fatalf("got %+v", got)
	}
	for i, c := range got {
		if c.Close != want[i] || i > 0 && c.TS-got[i-1].TS != 300 {
			t.Fatalf("candle %d: %+v", i, got)
		}
	}
	if f.interval != "5min" || f.size != 4 {
		t.Fatalf("asked %s x%d, want 5min x4 (one more for the candle in progress)", f.interval, f.size)
	}
}

func TestTDSourceKeepsLastClosedWhenMarketIsClosed(t *testing.T) {
	got, err := sourceAt(&fakeSeries{rows: series}, "2026-12-12T18:00:00Z").Candles(context.Background(), "AAPL", "5min", 10)
	if err != nil || len(got) != 4 || got[3].Close != 4.2 {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func TestTDSourceErrors(t *testing.T) {
	s := sourceAt(&fakeSeries{err: errors.New("boom")}, "2026-12-12T18:00:00Z")
	if _, err := s.Candles(context.Background(), "AAPL", "5min", 3); err == nil {
		t.Fatal("want the API error")
	}
	if _, err := s.Candles(context.Background(), "AAPL", "1day", 5); err == nil {
		t.Fatal("want an error for a daily interval")
	}
}

func TestTDSourceDropsInProgressCandleOffTheUTCGrid(t *testing.T) {
	// A stock's 1h candles start at :30; at 20:10 the 19:30 one is still open.
	f := &fakeSeries{rows: []twelvedata.Candle{{Date: "2026-12-11 18:30:00", Close: 1}, {Date: "2026-12-11 19:30:00", Close: 2}}}
	got, err := sourceAt(f, "2026-12-11T20:10:00Z").Candles(context.Background(), "AAPL", "1h", 5)
	if err != nil || len(got) != 1 || got[0].Close != 1 {
		t.Fatalf("got %+v, %v: want only the 18:30 candle", got, err)
	}
}
