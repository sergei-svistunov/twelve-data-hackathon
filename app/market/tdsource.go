package market

import (
	"context"
	"fmt"
	"time"

	"events/app/datasource/twelvedata"
)

var intervalSeconds = map[string]int64{
	"1min": 60, "5min": 300, "15min": 900, "30min": 1800, "45min": 2700,
	"1h": 3600, "2h": 7200, "4h": 14400,
}

// IntervalSeconds returns the length of an intraday interval name.
func IntervalSeconds(interval string) (int64, bool) {
	s, ok := intervalSeconds[interval]
	return s, ok
}

// Series is the Twelve Data call a warm-up needs.
type Series interface {
	RecentUTC(ctx context.Context, symbol, interval string, outputsize int) ([]twelvedata.Candle, error)
}

// TDSource fetches closed candles from /time_series with background priority:
// no user waits on a warm-up. Concurrent warm-ups of one interval share a
// request through the client's batching.
type TDSource struct {
	TD  Series
	Now func() time.Time
}

func NewTDSource(td Series) *TDSource { return &TDSource{TD: td, Now: time.Now} }

// Candles returns up to n closed candles, oldest first. The newest candle is
// dropped when it belongs to the interval still in progress.
func (s *TDSource) Candles(ctx context.Context, symbol, interval string, n int) ([]Candle, error) {
	secs, ok := intervalSeconds[interval]
	if !ok {
		return nil, fmt.Errorf("interval %q is not an intraday interval", interval)
	}
	rows, err := s.TD.RecentUTC(twelvedata.WithPriority(ctx, twelvedata.Background), symbol, interval, min(n+1, 5000))
	if err != nil {
		return nil, fmt.Errorf("time_series %s %s: %w", symbol, interval, err)
	}
	now := s.Now().Unix()
	out := make([]Candle, 0, len(rows))
	for _, r := range rows {
		t, err := time.ParseInLocation("2006-01-02 15:04:05", r.Date, time.UTC)
		if err != nil {
			t, err = time.ParseInLocation("2006-01-02", r.Date, time.UTC)
		}
		if err != nil {
			return nil, fmt.Errorf("time_series %s %s: bad datetime %q", symbol, interval, r.Date)
		}
		// By its own start: the API's grid may be off the UTC one.
		if t.Unix()+secs > now {
			continue
		}
		out = append(out, Candle{TS: t.Unix(), Open: r.Open, High: r.High, Low: r.Low, Close: r.Close})
	}
	if len(out) > n {
		out = out[len(out)-n:]
	}
	return out, nil
}
