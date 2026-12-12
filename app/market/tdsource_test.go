package market

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const seriesJSON = `{"meta":{"symbol":"BTC/USD"},"values":[
{"datetime":"2026-12-12 15:10:00","open":"4","high":"4.5","low":"3.5","close":"4.2"},
{"datetime":"2026-12-12 15:05:00","open":"3","high":"3.5","low":"2.5","close":"3.2"},
{"datetime":"2026-12-12 15:00:00","open":"2","high":"2.5","low":"1.5","close":"2.2"},
{"datetime":"2026-12-12 14:55:00","open":"1","high":"1.5","low":"0.5","close":"1.2"}],"status":"ok"}`

func newTestSource(h http.HandlerFunc, now string) (*TDSource, *httptest.Server) {
	srv := httptest.NewServer(h)
	s := NewTDSource("secret-key")
	s.BaseURL = srv.URL
	s.Limiter = nil
	at, _ := time.Parse(time.RFC3339, now)
	s.Now = func() time.Time { return at }
	return s, srv
}

func TestTDSourceDropsInProgressCandle(t *testing.T) {
	var query map[string][]string
	s, srv := newTestSource(func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.Query()
		_, _ = w.Write([]byte(seriesJSON))
	}, "2026-12-12T15:12:30Z")
	defer srv.Close()

	got, err := s.Candles(context.Background(), "BTC/USD", "5min", 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("got %+v", got)
	}
	want := []float64{1.2, 2.2, 3.2}
	for i, c := range got {
		if c.Close != want[i] {
			t.Fatalf("candle %d: %+v", i, c)
		}
		if i > 0 && c.TS-got[i-1].TS != 300 {
			t.Fatalf("not ascending by 5min: %+v", got)
		}
	}
	for k, v := range map[string]string{"symbol": "BTC/USD", "interval": "5min", "timezone": "UTC", "outputsize": "4", "apikey": "secret-key"} {
		if query[k][0] != v {
			t.Errorf("query %s=%v, want %s", k, query[k], v)
		}
	}
}

func TestTDSourceKeepsLastClosedWhenMarketIsClosed(t *testing.T) {
	s, srv := newTestSource(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(seriesJSON)) }, "2026-12-12T18:00:00Z")
	defer srv.Close()
	got, err := s.Candles(context.Background(), "AAPL", "5min", 10)
	if err != nil || len(got) != 4 || got[3].Close != 4.2 {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func TestTDSourceErrorRedactsKey(t *testing.T) {
	s, srv := newTestSource(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"code":429,"message":"run out of API credits","status":"error"}`))
	}, "2026-12-12T15:12:30Z")
	_, err := s.Candles(context.Background(), "BTC/USD", "5min", 3)
	if err == nil || !strings.Contains(err.Error(), "run out of API credits") {
		t.Fatalf("err: %v", err)
	}
	srv.Close()
	_, err = s.Candles(context.Background(), "BTC/USD", "5min", 3)
	if err == nil || strings.Contains(err.Error(), "secret-key") || !strings.Contains(err.Error(), "REDACTED") {
		t.Fatalf("connection error must hide the key: %v", err)
	}
}

func TestTDSourceRejectsDailyInterval(t *testing.T) {
	s := NewTDSource("k")
	if _, err := s.Candles(context.Background(), "AAPL", "1day", 5); err == nil {
		t.Fatal("want error")
	}
}
