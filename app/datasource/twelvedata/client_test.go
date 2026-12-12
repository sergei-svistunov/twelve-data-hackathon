package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testKey = "sekret-key-123"

type countingLimiter struct{ n atomic.Int32 }

func (l *countingLimiter) Wait(context.Context) error { l.n.Add(1); return nil }

func newTestClient(t *testing.T, h http.HandlerFunc) (*Client, *countingLimiter, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if got := r.Header.Get("Authorization"); got != "apikey "+testKey {
			t.Errorf("Authorization = %q", got)
		}
		if strings.Contains(r.URL.RawQuery, testKey) {
			t.Errorf("key leaked into the URL: %s", r.URL.RawQuery)
		}
		h(w, r)
	}))
	t.Cleanup(srv.Close)
	lim := &countingLimiter{}
	return New(Config{BaseURL: srv.URL, APIKey: testKey, Limiter: lim}), lim, &hits
}

func TestTimeSeriesSortsAndCaches(t *testing.T) {
	c, lim, hits := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/time_series" || q.Get("symbol") != "BTC/USD" || q.Get("interval") != "1day" || q.Get("outputsize") != "3" {
			t.Errorf("unexpected request %s", r.URL)
		}
		_, _ = w.Write([]byte(`{"meta":{},"values":[
			{"datetime":"2026-12-12","open":"1","high":"2","low":"0.5","close":"1.5","volume":"10"},
			{"datetime":"2026-12-11","open":"1","high":"2","low":"0.5","close":"1.25","volume":"10"},
			{"datetime":"2026-12-10","open":"1","high":"2","low":"0.5","close":"1.0"}],"status":"ok"}`))
	})
	for i := 0; i < 3; i++ {
		got, err := c.TimeSeries(context.Background(), "BTC/USD", "1day", 3)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 3 || got[0].Date != "2026-12-10" || got[2].Close != 1.5 || got[1].Volume != 10 {
			t.Fatalf("got %+v", got)
		}
	}
	if hits.Load() != 1 || lim.n.Load() != 1 {
		t.Fatalf("hits=%d limiter=%d, want 1 each", hits.Load(), lim.n.Load())
	}
}

func TestConcurrentIdenticalRequestsShareOneCall(t *testing.T) {
	release := make(chan struct{})
	c, _, hits := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		<-release
		_, _ = w.Write([]byte(`{"values":[{"datetime":"2026-12-11","close":"1"}],"status":"ok"}`))
	})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.TimeSeries(context.Background(), "AAPL", "1day", 5); err != nil {
				t.Error(err)
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	if hits.Load() != 1 {
		t.Fatalf("hits=%d, want 1", hits.Load())
	}
}

func TestIndicatorPicksOutput(t *testing.T) {
	c, _, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch r.URL.Path {
		case "/macd":
			if q.Get("fast_period") != "12" || q.Get("symbol") != "AAPL" {
				t.Errorf("unexpected macd request %s", r.URL)
			}
			_, _ = w.Write([]byte(`{"values":[{"datetime":"2026-12-11","macd":"2.5","macd_signal":"1.5","macd_hist":"1.0"},{"datetime":"2026-12-10","macd":"2.0","macd_signal":"1.4","macd_hist":"0.6"}],"status":"ok"}`))
		case "/rsi":
			_, _ = w.Write([]byte(`{"values":[{"datetime":"2026-12-11","rsi":"41.5"},{"datetime":"2026-12-10","rsi":null}],"status":"ok"}`))
		case "/stoch":
			_, _ = w.Write([]byte(`{"values":[{"datetime":"2026-12-11","slow_k":"1","slow_d":"2"}],"status":"ok"}`))
		}
	})
	ctx := context.Background()
	got, err := c.Indicator(ctx, "AAPL", IndicatorSpec{Name: "macd", Interval: "1day", Output: "macd_signal", Params: map[string]float64{"fast_period": 12}}, 2)
	if err != nil || len(got) != 2 || got[0].Date != "2026-12-10" || got[0].Value != 1.4 || got[1].Value != 1.5 {
		t.Fatalf("macd_signal: %+v, %v", got, err)
	}
	got, err = c.Indicator(ctx, "AAPL", IndicatorSpec{Name: "rsi", Interval: "1day"}, 2)
	if err != nil || len(got) != 1 || got[0].Value != 41.5 {
		t.Fatalf("rsi: %+v, %v", got, err)
	}
	if _, err = c.Indicator(ctx, "AAPL", IndicatorSpec{Name: "stoch", Interval: "1day"}, 2); err == nil || !strings.Contains(err.Error(), "output") {
		t.Fatalf("stoch without output: err = %v", err)
	}
	got, err = c.Indicator(ctx, "AAPL", IndicatorSpec{Name: "stoch", Interval: "1day", Output: "slow_d"}, 2)
	if err != nil || len(got) != 1 || got[0].Value != 2 {
		t.Fatalf("stoch slow_d: %+v, %v", got, err)
	}
}

func TestErrorBodiesWithHTTP200(t *testing.T) {
	c, _, hits := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("symbol") {
		case "LIMIT":
			_, _ = w.Write([]byte(`{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}`))
		case "NOPE":
			_, _ = w.Write([]byte(`{"code":400,"message":"**symbol** not found: NOPE.","status":"error"}`))
		case "HTTP":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("boom"))
		default:
			_, _ = w.Write([]byte(`{"status":"error","message":"odd"}`))
		}
	})
	ctx := context.Background()
	_, err := c.TimeSeries(ctx, "LIMIT", "1day", 5)
	var apiErr *APIError
	if !errors.Is(err, ErrRateLimited) || !errors.As(err, &apiErr) || apiErr.Code != 429 {
		t.Fatalf("429 body: %v", err)
	}
	_, err = c.TimeSeries(ctx, "NOPE", "1day", 5)
	if !errors.As(err, &apiErr) || !apiErr.NotFound() || errors.Is(err, ErrRateLimited) {
		t.Fatalf("400 body: %v", err)
	}
	_, err = c.TimeSeries(ctx, "HTTP", "1day", 5)
	if !errors.As(err, &apiErr) || apiErr.Code != 500 || apiErr.NotFound() {
		t.Fatalf("HTTP 500: %v", err)
	}
	if _, err = c.TimeSeries(ctx, "ODD", "1day", 5); !errors.As(err, &apiErr) {
		t.Fatalf("status error: %v", err)
	}
	before := hits.Load()
	_, _ = c.TimeSeries(ctx, "LIMIT", "1day", 5)
	if hits.Load() != before+1 {
		t.Fatal("errors must not be cached")
	}
}

func TestErrorsNeverContainTheKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":401,"message":"apikey=` + testKey + ` is invalid","status":"error"}`))
	}))
	url := srv.URL
	c := New(Config{BaseURL: url, APIKey: testKey, Limiter: &countingLimiter{}})
	_, err := c.TimeSeries(context.Background(), "AAPL", "1day", 1)
	if err == nil || strings.Contains(err.Error(), testKey) {
		t.Fatalf("api error leaks the key: %v", err)
	}
	srv.Close()
	_, err = c.TimeSeries(context.Background(), "AAPL", "1day", 2)
	if err == nil || strings.Contains(err.Error(), testKey) || strings.Contains(err.Error(), "apikey") {
		t.Fatalf("transport error: %v", err)
	}
	if got := c.redact("GET https://x/y?symbol=A&apikey=abc123&z=1"); strings.Contains(got, "abc123") {
		t.Fatalf("redact: %s", got)
	}
}

func TestFundamentalAndMissingKey(t *testing.T) {
	c, _, _ := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/earnings" || r.URL.Query().Get("symbol") != "AAPL" {
			t.Errorf("unexpected %s", r.URL)
		}
		_, _ = w.Write([]byte(`{"earnings":[{"surprise_prc":6.06}]}`))
	})
	v, err := c.Fundamental(context.Background(), "earnings", "AAPL")
	if err != nil {
		t.Fatal(err)
	}
	arr := v.(map[string]any)["earnings"].([]any)
	if arr[0].(map[string]any)["surprise_prc"] != 6.06 {
		t.Fatalf("got %v", v)
	}
	if _, err := New(Config{}).Fundamental(context.Background(), "earnings", "AAPL"); !errors.Is(err, ErrNoAPIKey) {
		t.Fatalf("err = %v", err)
	}
}

func TestTokenBucketPaces(t *testing.T) {
	b := NewTokenBucket(6000, 3)
	start := time.Now()
	for i := 0; i < 8; i++ {
		if err := b.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if d := time.Since(start); d < 40*time.Millisecond || d > 400*time.Millisecond {
		t.Fatalf("8 waits with burst 3 at 100/s took %v, want about 50ms", d)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	slow := NewTokenBucket(1, 1)
	_ = slow.Wait(context.Background())
	if err := slow.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

func TestCacheNeverExceedsCap(t *testing.T) {
	var c cache
	for i := 0; i < maxCacheEntries+500; i++ {
		key := "k" + strconv.Itoa(i)
		if _, err := c.do(context.Background(), key, time.Hour, func() (any, error) { return i, nil }); err != nil {
			t.Fatal(err)
		}
		if len(c.m) > maxCacheEntries {
			t.Fatalf("cache holds %d entries, cap %d", len(c.m), maxCacheEntries)
		}
	}
	if v, _ := c.do(context.Background(), "k"+strconv.Itoa(maxCacheEntries+499), time.Hour, func() (any, error) { return -1, nil }); v != maxCacheEntries+499 {
		t.Fatalf("newest entry was not kept: %v", v)
	}
}

func TestConcurrentRequestsShareOneBatch(t *testing.T) {
	var calls atomic.Int32
	var asked url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		asked = r.URL.Query()
		_, _ = io.WriteString(w, `{
"AAPL":{"values":[{"datetime":"2026-12-11","close":"3"},{"datetime":"2026-12-10","close":"2"},{"datetime":"2026-12-09","close":"1"}],"status":"ok"},
"MSFT":{"values":[{"datetime":"2026-12-11","close":"30"},{"datetime":"2026-12-10","close":"20"}],"status":"ok"},
"NOPE":{"code":404,"message":"**symbol** not found: NOPE","status":"error"}}`)
	}))
	defer srv.Close()
	c := New(Config{BaseURL: srv.URL, APIKey: "k", Limiter: NewTokenBucket(6000, 100)})

	type res struct {
		n   int
		err error
	}
	got := map[string]res{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for sym, size := range map[string]int{"AAPL": 3, "MSFT": 1, "NOPE": 2} {
		wg.Go(func() {
			cs, err := c.TimeSeries(context.Background(), sym, "1day", size)
			mu.Lock()
			got[sym] = res{len(cs), err}
			mu.Unlock()
		})
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("%d calls, want one batch", calls.Load())
	}
	if syms := strings.Split(asked.Get("symbol"), ","); len(syms) != 3 || asked.Get("outputsize") != "3" {
		t.Fatalf("asked %v, want 3 symbols with the largest outputsize", asked)
	}
	if got["AAPL"].n != 3 || got["MSFT"].n != 1 || got["AAPL"].err != nil || got["MSFT"].err != nil {
		t.Fatalf("results %+v: each caller gets its own symbol, trimmed to its outputsize", got)
	}
	var apiErr *APIError
	if !errors.As(got["NOPE"].err, &apiErr) || !apiErr.NotFound() {
		t.Fatalf("NOPE: %v, want its own not-found error", got["NOPE"].err)
	}
}

func TestCanceledCallerLeavesBatchToOthers(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		_, _ = io.WriteString(w, `{"AAPL":{"values":[{"datetime":"2026-12-11","close":"3"}],"status":"ok"},"MSFT":{"values":[{"datetime":"2026-12-11","close":"4"}],"status":"ok"}}`)
	}))
	defer srv.Close()
	c := New(Config{BaseURL: srv.URL, APIKey: "k", Limiter: NewTokenBucket(6000, 100)})
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 2)
	go func() { _, err := c.TimeSeries(ctx, "AAPL", "1day", 1); errc <- err }()
	go func() { _, err := c.TimeSeries(context.Background(), "MSFT", "1day", 1); errc <- err }()
	time.Sleep(2 * batchWindow)
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled caller: %v", err)
	}
	close(release)
	if err := <-errc; err != nil {
		t.Fatalf("the other caller must still get its answer: %v", err)
	}
}

func TestAbandonedBatchIsNotJoined(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"values":[{"datetime":"2026-12-11","close":"3"}],"status":"ok"}`)
	}))
	defer srv.Close()
	c := New(Config{BaseURL: srv.URL, APIKey: "k", Limiter: NewTokenBucket(6000, 100)})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _, _ = c.TimeSeries(ctx, "AAA", "1day", 1); close(done) }()
	time.Sleep(5 * time.Millisecond)
	cancel()
	<-done
	time.Sleep(5 * time.Millisecond) // the AfterFunc runs in its own goroutine
	if _, err := c.TimeSeries(context.Background(), "BBB", "1day", 1); err != nil {
		t.Fatalf("a live caller after every other caller left: %v", err)
	}
}

func TestLongSymbolsSplitBatches(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(tdtestBatch(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if len(r.URL.RawQuery) > 8000 {
			w.WriteHeader(http.StatusRequestURITooLong)
			return
		}
		_, _ = io.WriteString(w, `{"values":[{"datetime":"2026-12-11","close":"3"}],"status":"ok"}`)
	}))
	defer srv.Close()
	c := New(Config{BaseURL: srv.URL, APIKey: "k", Limiter: NewTokenBucket(6000, 100)})
	var wg sync.WaitGroup
	var failed atomic.Int32
	for i := range MaxBatch {
		wg.Go(func() {
			sym := fmt.Sprintf("%03d", i) + strings.Repeat("/", 61)
			if _, err := c.TimeSeries(context.Background(), sym, "1day", 1); err != nil {
				failed.Add(1)
			}
		})
	}
	wg.Wait()
	if failed.Load() != 0 || calls.Load() < 2 {
		t.Fatalf("%d failed in %d calls: 120 symbols of 64 encoded-heavy bytes must split below the URL limit", failed.Load(), calls.Load())
	}
}

// tdtestBatch counts one call per HTTP request and answers a batch keyed by symbol.
func tdtestBatch(h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		h(rec, r)
		if rec.Code != http.StatusOK {
			w.WriteHeader(rec.Code)
			return
		}
		syms := strings.Split(r.URL.Query().Get("symbol"), ",")
		if len(syms) == 1 {
			_, _ = w.Write(rec.Body.Bytes())
			return
		}
		out := map[string]json.RawMessage{}
		for _, s := range syms {
			out[s] = rec.Body.Bytes()
		}
		_ = json.NewEncoder(w).Encode(out)
	})
}
