package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"
)

const defaultBaseURL = "https://api.twelvedata.com"

var intervalSeconds = map[string]int64{
	"1min": 60, "5min": 300, "15min": 900, "30min": 1800, "45min": 2700,
	"1h": 3600, "2h": 7200, "4h": 14400,
}

// IntervalSeconds returns the length of an intraday interval name.
func IntervalSeconds(interval string) (int64, bool) {
	s, ok := intervalSeconds[interval]
	return s, ok
}

// TDSource fetches closed candles from the Twelve Data /time_series endpoint.
// Requests are spaced by MinGap so a burst of warm-ups cannot exhaust the
// per-minute credit budget.
type TDSource struct {
	BaseURL string
	APIKey  string
	Client  *http.Client
	Now     func() time.Time
	MinGap  time.Duration

	gate chan struct{}
}

func NewTDSource(apiKey string) *TDSource {
	s := &TDSource{
		BaseURL: defaultBaseURL, APIKey: apiKey, Now: time.Now,
		Client: &http.Client{Timeout: 20 * time.Second},
		MinGap: 200 * time.Millisecond,
		gate:   make(chan struct{}, 1),
	}
	s.gate <- struct{}{}
	return s
}

var apiKeyParam = regexp.MustCompile(`(?i)(apikey=)[^&\s"]+`)

func redact(err error) error {
	return errors.New(apiKeyParam.ReplaceAllString(err.Error(), "${1}REDACTED"))
}

// wait takes the single rate-limit slot and releases it after MinGap.
func (s *TDSource) wait(ctx context.Context) error {
	if s.gate == nil {
		return ctx.Err()
	}
	select {
	case <-s.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	time.AfterFunc(s.MinGap, func() { s.gate <- struct{}{} })
	return nil
}

type timeSeries struct {
	Status  string `json:"status"`
	Code    int    `json:"code"`
	Message string `json:"message"`
	Values  []struct {
		Datetime string `json:"datetime"`
		Open     string `json:"open"`
		High     string `json:"high"`
		Low      string `json:"low"`
		Close    string `json:"close"`
	} `json:"values"`
}

// Candles returns up to n closed candles, oldest first. The newest candle is
// dropped when it belongs to the interval still in progress.
func (s *TDSource) Candles(ctx context.Context, symbol, interval string, n int) ([]Candle, error) {
	secs, ok := intervalSeconds[interval]
	if !ok {
		return nil, fmt.Errorf("interval %q is not an intraday interval", interval)
	}
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	q := url.Values{}
	q.Set("symbol", symbol)
	q.Set("interval", interval)
	q.Set("outputsize", strconv.Itoa(min(n+1, 5000)))
	q.Set("timezone", "UTC")
	q.Set("order", "DESC")
	q.Set("apikey", s.APIKey)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.BaseURL+"/time_series?"+q.Encode(), nil)
	if err != nil {
		return nil, redact(err)
	}
	resp, err := s.Client.Do(req)
	if err != nil {
		return nil, redact(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, redact(err)
	}
	var ts timeSeries
	if err := json.Unmarshal(body, &ts); err != nil {
		return nil, fmt.Errorf("time_series %s %s: HTTP %d: invalid JSON", symbol, interval, resp.StatusCode)
	}
	if ts.Status == "error" || resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("time_series %s %s: HTTP %d: %s", symbol, interval, resp.StatusCode, ts.Message)
	}
	current := Bucket(s.Now().Unix(), secs)
	out := make([]Candle, 0, len(ts.Values))
	for i := len(ts.Values) - 1; i >= 0; i-- {
		v := ts.Values[i]
		t, err := time.ParseInLocation("2006-01-02 15:04:05", v.Datetime, time.UTC)
		if err != nil {
			t, err = time.ParseInLocation("2006-01-02", v.Datetime, time.UTC)
		}
		if err != nil {
			return nil, fmt.Errorf("time_series %s %s: bad datetime %q", symbol, interval, v.Datetime)
		}
		c := Candle{TS: t.Unix()}
		if c.Open, err = strconv.ParseFloat(v.Open, 64); err != nil {
			return nil, fmt.Errorf("time_series %s %s: bad open %q", symbol, interval, v.Open)
		}
		if c.High, err = strconv.ParseFloat(v.High, 64); err != nil {
			return nil, fmt.Errorf("time_series %s %s: bad high %q", symbol, interval, v.High)
		}
		if c.Low, err = strconv.ParseFloat(v.Low, 64); err != nil {
			return nil, fmt.Errorf("time_series %s %s: bad low %q", symbol, interval, v.Low)
		}
		if c.Close, err = strconv.ParseFloat(v.Close, 64); err != nil {
			return nil, fmt.Errorf("time_series %s %s: bad close %q", symbol, interval, v.Close)
		}
		if c.TS >= current {
			continue
		}
		out = append(out, c)
	}
	if len(out) > n {
		out = out[len(out)-n:]
	}
	return out, nil
}
