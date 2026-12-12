package market

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"events/app/datasource/twelvedata"
	"events/app/platform/config"
)

// golden is a recorded Twelve Data response set: closed candles plus the API's
// own indicator values for the same candles.
type golden struct {
	Symbol   string
	Interval string
	TS       []int64
	Close    []float64
	Series   map[string]map[int64]float64
}

type goldenIndicator struct {
	endpoint string
	outputs  []string
	params   Params
}

var goldenIndicators = []goldenIndicator{
	{"sma", []string{"sma"}, nil},
	{"ema", []string{"ema"}, nil},
	{"rsi", []string{"rsi"}, nil},
	{"roc", []string{"roc"}, nil},
	{"macd", []string{"macd", "macd_signal", "macd_hist"}, nil},
	{"bbands", []string{"upper_band", "middle_band", "lower_band"}, nil},
}

func (g *golden) path() string {
	name := strings.NewReplacer("/", "_").Replace(g.Symbol) + "_" + g.Interval + ".json"
	return filepath.Join("testdata", name)
}

// skipWarm ignores the first candles: the API seeds its EMA-style values from a
// longer history than the 300 candles recorded here, and that seed fades out
// within about 200 candles, which is also the warm-up size the engine fetches.
const skipWarm = 200

const tolerance = 0.5 // percent

type deviation struct{ rel, abs float64 }

// compare returns, per output, the worst deviation in percent: relative to the
// API value, and relative to the close (meaningful when the value is near zero).
func (g *golden) compare(t testing.TB) map[string]deviation {
	t.Helper()
	worst := map[string]deviation{}
	for _, gi := range goldenIndicators {
		for _, out := range gi.outputs {
			calc, err := New(gi.endpoint, gi.params)
			if err != nil {
				t.Fatal(err)
			}
			for i, c := range g.Close {
				calc.Push(c)
				if i < skipWarm {
					continue
				}
				ours, ok := calc.Value(out)
				api, has := g.Series[out][g.TS[i]]
				if !ok || !has {
					continue
				}
				d := worst[out]
				d.rel = math.Max(d.rel, math.Abs(ours-api)/math.Max(math.Abs(api), 1e-12)*100)
				d.abs = math.Max(d.abs, math.Abs(ours-api)/c*100)
				worst[out] = d
			}
		}
	}
	return worst
}

func TestGoldenAgainstTwelveData(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join("testdata", "*.json"))
	if len(files) == 0 {
		t.Skip("no golden fixtures")
	}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var g golden
		if err := json.Unmarshal(raw, &g); err != nil {
			t.Fatal(err)
		}
		for out, d := range g.compare(t) {
			t.Logf("%s %s %-12s max deviation %.5f%% (%.6f%% of price)", g.Symbol, g.Interval, out, d.rel, d.abs)
			if d.rel > tolerance {
				t.Errorf("%s %s %s: deviates %.4f%%, limit %.1f%%", g.Symbol, g.Interval, out, d.rel, tolerance)
			}
		}
	}
}

// TestRecordGolden fetches 300 real candles and the API's indicator values,
// stores them under testdata and prints the worst deviation per indicator.
// It spends credits, so it only runs with TD_ACCURACY=1 and TD_API_KEY (or ../../.env) set.
func TestRecordGolden(t *testing.T) {
	config.LoadDotEnv("../../.env")
	key := os.Getenv("TD_API_KEY")
	if os.Getenv("TD_ACCURACY") != "1" || key == "" {
		t.Skip("set TD_ACCURACY=1 and TD_API_KEY to record against the live API")
	}
	src := NewTDSource(twelvedata.New(twelvedata.Config{APIKey: key}))
	for _, symbol := range []string{"BTC/USD", "EUR/USD"} {
		const interval = "5min"
		candles, err := src.Candles(context.Background(), symbol, interval, 300)
		if err != nil {
			t.Fatal(err)
		}
		g := golden{Symbol: symbol, Interval: interval, Series: map[string]map[int64]float64{}}
		for _, c := range candles {
			g.TS = append(g.TS, c.TS)
			g.Close = append(g.Close, c.Close)
		}
		for _, gi := range goldenIndicators {
			time.Sleep(300 * time.Millisecond)
			vals, err := fetchIndicator(key, gi.endpoint, symbol, interval, 300)
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range vals {
				g.Series[k] = v
			}
		}
		raw, _ := json.MarshalIndent(&g, "", " ")
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(g.path(), raw, 0o644); err != nil {
			t.Fatal(err)
		}
		for out, d := range g.compare(t) {
			fmt.Printf("ACCURACY %s %s %-12s max dev %.5f%% of value, %.6f%% of price\n", symbol, interval, out, d.rel, d.abs)
		}
	}
}

func fetchIndicator(key, endpoint, symbol, interval string, n int) (map[string]map[int64]float64, error) {
	q := url.Values{}
	q.Set("symbol", symbol)
	q.Set("interval", interval)
	q.Set("outputsize", strconv.Itoa(n))
	q.Set("timezone", "UTC")
	req, err := http.NewRequest(http.MethodGet, twelvedata.DefaultBaseURL+"/"+endpoint+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "apikey "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var doc struct {
		Status  string              `json:"status"`
		Message string              `json:"message"`
		Values  []map[string]string `json:"values"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("%s: invalid JSON", endpoint)
	}
	if doc.Status == "error" {
		return nil, fmt.Errorf("%s: %s", endpoint, doc.Message)
	}
	out := map[string]map[int64]float64{}
	for _, row := range doc.Values {
		ts, err := time.ParseInLocation("2006-01-02 15:04:05", row["datetime"], time.UTC)
		if err != nil {
			return nil, fmt.Errorf("%s: bad datetime %q", endpoint, row["datetime"])
		}
		for k, v := range row {
			if k == "datetime" {
				continue
			}
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				continue
			}
			if out[k] == nil {
				out[k] = map[int64]float64{}
			}
			out[k][ts.Unix()] = f
		}
	}
	return out, nil
}
