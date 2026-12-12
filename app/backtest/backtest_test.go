package backtest

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"events/app/datasource/twelvedata"
	"events/app/datasource/twelvedata/tdtest"
	"events/app/rule"
)

type fixtureCandle struct {
	Date  string  `json:"date"`
	Close float64 `json:"close"`
	RSI14 float64 `json:"rsi_14"`
	SMA20 float64 `json:"sma_20"`
}

type fixtures struct {
	Candles  map[string][]fixtureCandle `json:"candles"`
	Earnings map[string]any             `json:"earnings"`
}

func loadFixtures(t *testing.T) fixtures {
	t.Helper()
	var f fixtures
	raw, err := os.ReadFile("testdata/public_candles.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// fakeAPI serves the public candles as Twelve Data would, newest first, plus a still-open candle
// dated today for every symbol whose series reaches yesterday.
func fakeAPI(t *testing.T, f fixtures, today string, hits *atomic.Int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(tdtest.Batch(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		q := r.URL.Query()
		sym := q.Get("symbol")
		rows := f.Candles[sym]
		if rows == nil && r.URL.Path != "/earnings" {
			_, _ = fmt.Fprint(w, `{"code":400,"message":"**symbol** not found","status":"error"}`)
			return
		}
		size, _ := strconv.Atoi(q.Get("outputsize"))
		if size > 0 && size < len(rows) {
			rows = rows[len(rows)-size:]
		}
		open := fixtureCandle{Date: today, Close: 1, RSI14: 1, SMA20: 1}
		withOpen := append(slices.Clone(rows), open)
		if sym == "AAPL" || sym == "MSFT" || sym == "SPY" {
			withOpen = rows
		}
		var vals []map[string]string
		for i := len(withOpen) - 1; i >= 0; i-- {
			c := withOpen[i]
			row := map[string]string{"datetime": c.Date}
			switch r.URL.Path {
			case "/time_series":
				row["close"] = strconv.FormatFloat(c.Close, 'f', -1, 64)
			case "/rsi":
				if q.Get("time_period") != "14" || q.Get("interval") != "1day" {
					_, _ = fmt.Fprint(w, `{"code":400,"message":"unexpected rsi params","status":"error"}`)
					return
				}
				row["rsi"] = strconv.FormatFloat(c.RSI14, 'f', -1, 64)
			case "/sma":
				if q.Get("time_period") != "20" || q.Get("interval") != "1day" {
					_, _ = fmt.Fprint(w, `{"code":400,"message":"unexpected sma params","status":"error"}`)
					return
				}
				row["sma"] = strconv.FormatFloat(c.SMA20, 'f', -1, 64)
			case "/macd":
				row["macd"] = strconv.FormatFloat(c.Close, 'f', -1, 64)
				row["macd_signal"] = "0"
			case "/earnings":
				doc, ok := f.Earnings[sym]
				if !ok {
					_, _ = fmt.Fprint(w, `{"code":404,"message":"no earnings for this symbol","status":"error"}`)
					return
				}
				_ = json.NewEncoder(w).Encode(doc)
				return
			default:
				w.WriteHeader(http.StatusNotFound)
				return
			}
			vals = append(vals, row)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"meta": map[string]any{}, "values": vals, "status": "ok"})
	})))
	t.Cleanup(srv.Close)
	return srv
}

type fakeRules map[string]*rule.Rule

func (f fakeRules) Get(_ context.Context, user, id string) (*rule.Rule, error) {
	if r, ok := f[user+"/"+id]; ok {
		return r, nil
	}
	return nil, rule.ErrNotFound
}

type env struct {
	router *gin.Engine
	rules  fakeRules
	hits   *atomic.Int32
}

func newEnv(t *testing.T) *env {
	t.Helper()
	var hits atomic.Int32
	srv := fakeAPI(t, loadFixtures(t), "2026-12-12", &hits)
	client := twelvedata.New(twelvedata.Config{BaseURL: srv.URL, APIKey: "test-key"})
	svc := NewService(nil, client)
	svc.now = func() time.Time { return time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC) }
	e := &env{rules: fakeRules{}, hits: &hits}
	svc.rules = e.rules
	gin.SetMode(gin.ReleaseMode)
	e.router = gin.New()
	NewController(svc).Register(e.router.Group("/"))
	return e
}

func (e *env) add(t *testing.T, id string, body any) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	r, err := rule.Parse(raw)
	if err != nil {
		t.Fatalf("rule %s: %v", id, err)
	}
	r.ID = id
	e.rules["u1/"+id] = r
}

func (e *env) get(path string) (int, []byte) {
	rec := httptest.NewRecorder()
	e.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec.Code, rec.Body.Bytes()
}

type alertJSON struct {
	Symbol      string         `json:"symbol"`
	TriggeredAt string         `json:"triggered_at"`
	Values      map[string]any `json:"values"`
}

func (e *env) backtest(t *testing.T, id string, days int) []alertJSON {
	t.Helper()
	code, body := e.get(fmt.Sprintf("/users/u1/rules/%s/backtest?days=%d", id, days))
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, body)
	}
	var resp struct {
		Alerts []alertJSON `json:"alerts"`
	}
	if err := json.Unmarshal(body, &resp); err != nil || resp.Alerts == nil {
		t.Fatalf("bad body %s (%v)", body, err)
	}
	return resp.Alerts
}

type publicCase struct {
	ID       string          `json:"id"`
	Rule     json.RawMessage `json:"rule"`
	Days     int             `json:"days"`
	Expected []struct {
		Symbol string `json:"symbol"`
		Date   string `json:"date"`
	} `json:"expected"`
}

func TestPublicCases(t *testing.T) {
	raw, err := os.ReadFile("testdata/public_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Daily        []publicCase `json:"daily"`
		Fundamentals []publicCase `json:"fundamentals"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	e := newEnv(t)
	cases := append(doc.Daily, doc.Fundamentals...)
	if len(cases) != 16 {
		t.Fatalf("expected 16 cases, got %d", len(cases))
	}
	for _, c := range cases {
		t.Run(c.ID, func(t *testing.T) {
			e.add(t, c.ID, c.Rule)
			got := e.backtest(t, c.ID, c.Days)
			var gotKeys, wantKeys []string
			for _, a := range got {
				gotKeys = append(gotKeys, a.Symbol+" "+a.TriggeredAt)
				if _, ok := a.Values["price"].(float64); !ok {
					t.Errorf("alert %+v has no price", a)
				}
			}
			for _, w := range c.Expected {
				wantKeys = append(wantKeys, w.Symbol+" "+w.Date)
			}
			if !slices.IsSortedFunc(got, func(a, b alertJSON) int {
				return cmp.Or(cmp.Compare(a.TriggeredAt, b.TriggeredAt), cmp.Compare(a.Symbol, b.Symbol))
			}) {
				t.Errorf("alerts are not ordered by date then symbol: %v", gotKeys)
			}
			slices.Sort(gotKeys)
			slices.Sort(wantKeys)
			if !slices.Equal(gotKeys, wantKeys) {
				t.Fatalf("got  %v\nwant %v", gotKeys, wantKeys)
			}
		})
	}
}

func TestRequestErrors(t *testing.T) {
	e := newEnv(t)
	e.add(t, "intraday", map[string]any{"name": "x", "symbols": []string{"AAPL"}, "condition": map[string]any{
		"left": map[string]any{"indicator": map[string]any{"name": "rsi", "interval": "5min"}}, "op": "lt", "right": map[string]any{"value": 30}}})
	e.add(t, "ok", map[string]any{"name": "x", "symbols": []string{"AAPL"}, "condition": map[string]any{
		"left": map[string]any{"price": map[string]any{}}, "op": "gt", "right": map[string]any{"value": 1000}}})
	e.add(t, "nosym", map[string]any{"name": "x", "symbols": []string{"NOPE"}, "condition": map[string]any{
		"left": map[string]any{"price": map[string]any{}}, "op": "gt", "right": map[string]any{"value": 1}}})
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/users/u1/rules/intraday/backtest", 400},
		{"/users/u1/rules/nosym/backtest", 400},
		{"/users/u1/rules/ok/backtest?days=0", 400},
		{"/users/u1/rules/ok/backtest?days=366", 400},
		{"/users/u1/rules/ok/backtest?days=abc", 400},
		{"/users/other/rules/ok/backtest", 404},
		{"/users/u1/rules/missing/backtest", 404},
		{"/users/u1/rules/ok/backtest", 200},
		{"/users/u1/rules/ok/backtest?days=365", 200},
	} {
		if code, body := e.get(tc.path); code != tc.want {
			t.Errorf("%s: status %d, want %d (%s)", tc.path, code, tc.want, body)
		}
	}
	_, body := e.get("/users/u1/rules/intraday/backtest")
	if string(body) == "" || !json.Valid(body) {
		t.Errorf("body %q", body)
	}
}

func TestOpenCandleIsExcluded(t *testing.T) {
	e := newEnv(t)
	e.add(t, "r", map[string]any{"name": "x", "symbols": []string{"BTC/USD"}, "condition": map[string]any{
		"left": map[string]any{"price": map[string]any{}}, "op": "lt", "right": map[string]any{"value": 2}}})
	if got := e.backtest(t, "r", 5); len(got) != 0 {
		t.Fatalf("the open candle (close 1, dated today) fired: %+v", got)
	}
}

func TestSharedFetchesAndCaching(t *testing.T) {
	e := newEnv(t)
	e.add(t, "r", map[string]any{"name": "x", "symbols": []string{"AAPL"}, "condition": map[string]any{"all": []any{
		map[string]any{"left": map[string]any{"indicator": map[string]any{"name": "rsi", "interval": "1day"}}, "op": "lt", "right": map[string]any{"value": 50}},
		map[string]any{"left": map[string]any{"indicator": map[string]any{"name": "RSI", "interval": "1day", "time_period": 14}}, "op": "gt", "right": map[string]any{"value": 10}},
		map[string]any{"left": map[string]any{"price": map[string]any{}}, "op": "gt", "right": map[string]any{"value": 1}},
		map[string]any{"left": map[string]any{"field": "earnings.earnings.0.eps_actual"}, "op": "gt", "right": map[string]any{"value": 1}},
		map[string]any{"left": map[string]any{"field": "earnings.earnings.0.eps_estimate"}, "op": "gt", "right": map[string]any{"value": 1}},
	}}})
	e.backtest(t, "r", 30)
	if got := e.hits.Load(); got != 3 {
		t.Fatalf("one rule used rsi twice and two earnings fields: %d requests, want 3 (time_series, rsi, earnings)", got)
	}
	e.backtest(t, "r", 30)
	if got := e.hits.Load(); got != 3 {
		t.Fatalf("repeating the backtest cost %d more requests", got-3)
	}
}

func TestMultiOutputIndicator(t *testing.T) {
	e := newEnv(t)
	cond := func(left map[string]any, op string, v float64) map[string]any {
		return map[string]any{"name": "x", "symbols": []string{"SPY"}, "condition": map[string]any{"left": left, "op": op, "right": map[string]any{"value": v}}}
	}
	macd := func(output string) map[string]any {
		return map[string]any{"indicator": map[string]any{"name": "macd", "interval": "1day", "output": output}}
	}
	e.add(t, "price", cond(map[string]any{"price": map[string]any{}}, "lt", 710))
	e.add(t, "macd", cond(macd("macd"), "lt", 710))
	e.add(t, "signal", cond(macd("macd_signal"), "gt", 1))
	want := e.backtest(t, "price", 30)
	if len(want) == 0 {
		t.Fatal("fixture has no SPY close below 710")
	}
	dates := func(as []alertJSON) (out []string) {
		for _, a := range as {
			out = append(out, a.TriggeredAt)
		}
		return out
	}
	if got := e.backtest(t, "macd", 30); !slices.Equal(dates(got), dates(want)) {
		t.Fatalf("macd output: got %v want %v", dates(got), dates(want))
	}
	if got := e.backtest(t, "signal", 30); len(got) != 0 {
		t.Fatalf("macd_signal is 0 on every day: %+v", got)
	}
}

func TestReplaySeedsEdgeState(t *testing.T) {
	r, err := rule.Parse([]byte(`{"name":"x","symbols":["A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":10}}}`))
	if err != nil {
		t.Fatal(err)
	}
	days := []Day{{Date: "d0", Close: 11}, {Date: "d1", Close: 12}, {Date: "d2", Close: 5}, {Date: "d3", Close: 11}}
	if got := Replay(r, days, nil, 1); len(got) != 1 || got[0].Date != "d3" {
		t.Fatalf("seeded: %+v", got)
	}
	if got := Replay(r, days, nil, 0); len(got) != 2 || got[0].Date != "d0" {
		t.Fatalf("unseeded: %+v", got)
	}
}

func TestResolveField(t *testing.T) {
	var doc any
	if err := json.Unmarshal([]byte(`{"a":[{"b":1.5},{"b":"2.5"},{"b":"x"}],"c":{"d":null},"e":true}`), &doc); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path string
		want float64
		ok   bool
	}{
		{"a.0.b", 1.5, true}, {"a.1.b", 2.5, true}, {"a.2.b", 0, false}, {"a.3.b", 0, false}, {"a.-1.b", 0, false},
		{"a.x.b", 0, false}, {"c.d", 0, false}, {"c.d.e", 0, false}, {"e", 0, false}, {"zz", 0, false}, {"a.0", 0, false},
	} {
		if got, ok := resolveField(doc, tc.path); got != tc.want || ok != tc.ok {
			t.Errorf("%s = %v, %v; want %v, %v", tc.path, got, ok, tc.want, tc.ok)
		}
	}
}

func TestFieldValueAcceptsBothStatisticsSpellings(t *testing.T) {
	var stats, earnings any
	if err := json.Unmarshal([]byte(`{"meta":{"symbol":"AAPL"},"statistics":{"valuations_metrics":{"trailing_pe":31.5}}}`), &stats); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"earnings":[{"surprise_prc":13.45}]}`), &earnings); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		doc  any
		path string
		want float64
		ok   bool
	}{
		{stats, "statistics.valuations_metrics.trailing_pe", 31.5, true},
		{stats, "statistics.statistics.valuations_metrics.trailing_pe", 31.5, true},
		{stats, "statistics.valuations_metrics.forward_pe", 0, false},
		{earnings, "earnings.earnings.0.surprise_prc", 13.45, true},
		{earnings, "earnings.0.surprise_prc", 13.45, true},
		{earnings, "earnings.earnings.1.surprise_prc", 0, false},
	} {
		if got, ok := fieldValue(tc.doc, tc.path); got != tc.want || ok != tc.ok {
			t.Errorf("%s = %v, %v; want %v, %v", tc.path, got, ok, tc.want, tc.ok)
		}
	}
}
