package rule

import (
	"slices"
	"strings"
	"testing"
)

func TestParseInvalid(t *testing.T) {
	cases := []struct{ name, body, want string }{
		{"interval", `{"symbols":["EUR/USD"],"condition":{"left":{"indicator":{"name":"rsi","interval":"13min","time_period":14}},"op":"lt","right":{"value":30}}}`, "condition.left.indicator.interval"},
		{"operator", `{"symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"between","right":{"value":1}}}`, "condition.op"},
		{"operand", `{"symbols":["EUR/USD"],"condition":{"left":{"vibes":{}},"op":"gt","right":{"value":1}}}`, "condition.left"},
		{"missing right", `{"symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt"}}`, "condition.right"},
		{"empty symbols", `{"symbols":[],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`, "symbols"},
		{"malformed", `{"name": `, "invalid JSON"},
		{"nested path", `{"symbols":["A"],"condition":{"all":[{"left":{"price":{}},"op":"gt","right":{"value":1}},{"any":[{"left":{"price":{}},"op":"nope","right":{"value":1}}]}]}}`, "condition.all[1].any[0].op"},
		{"empty all", `{"symbols":["A"],"condition":{"all":[]}}`, "condition.all"},
		{"mixed", `{"symbols":["A"],"condition":{"all":[{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":1}},{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"lt","right":{"value":1}}]}}`, "cannot mix"},
		{"stream indicator", `{"symbols":["A"],"condition":{"left":{"indicator":{"name":"adx","interval":"5min"}},"op":"lt","right":{"value":1}}}`, "not supported on the stream"},
		{"bad field", `{"symbols":["A"],"condition":{"left":{"field":"../time_series.x"},"op":"lt","right":{"value":1}}}`, "must be a Twelve Data endpoint name"},
		{"const string", `{"symbols":["A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":"1"}}}`, "finite JSON number"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse([]byte(c.body))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want error containing %q, got %v", c.want, err)
			}
		})
	}
}

func TestParseValid(t *testing.T) {
	r, err := Parse([]byte(`{"name":"x","symbols":["AAPL","AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if r.Mode != Daily || len(r.Symbols) != 1 {
		t.Fatalf("mode=%v symbols=%v", r.Mode, r.Symbols)
	}
	r, err = Parse([]byte(`{"symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}`))
	if err != nil || r.Mode != Stream || r.Slots() != 1 {
		t.Fatalf("err=%v mode=%v", err, r.Mode)
	}
}

type fakeEnv struct {
	price float64
	ok    bool
	ind   map[string]float64
}

func (e *fakeEnv) Price() (float64, bool) { return e.price, e.ok }
func (e *fakeEnv) Indicator(i *Indicator) (float64, bool) {
	v, ok := e.ind[i.Key]
	return v, ok
}
func (e *fakeEnv) Field(string) (float64, bool) { return 0, false }

func steps(t *testing.T, body string, prices ...float64) []bool {
	t.Helper()
	r, err := Parse([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	st := r.NewState()
	env := &fakeEnv{ok: true}
	out := make([]bool, len(prices))
	for i, p := range prices {
		env.price = p
		out[i] = r.Step(env, &st)
	}
	return out
}

func TestCrossesAbove(t *testing.T) {
	body := `{"symbols":["A"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}}`
	got := steps(t, body, 11, 9, 10, 11, 12, 9, 11)
	want := []bool{false, false, false, true, false, false, true}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("step %d: got %v want %v (all %v)", i, got[i], want[i], got)
		}
	}
}

func TestCrossesBelow(t *testing.T) {
	body := `{"symbols":["A"],"condition":{"left":{"price":{}},"op":"crosses_below","right":{"value":10}}}`
	got := steps(t, body, 9, 11, 10, 9, 8, 11, 9)
	want := []bool{false, false, false, true, false, false, true}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("step %d: got %v want %v (all %v)", i, got[i], want[i], got)
		}
	}
}

func TestEdgeTriggeredRearms(t *testing.T) {
	body := `{"symbols":["A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":10}}}`
	got := steps(t, body, 11, 12, 9, 13, 14)
	want := []bool{true, false, false, true, false}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("step %d: got %v want %v", i, got[i], want[i])
		}
	}
}

func TestCrossingMemoryUpdatedWithoutShortCircuit(t *testing.T) {
	body := `{"symbols":["A"],"condition":{"all":[{"left":{"price":{}},"op":"gt","right":{"value":100}},{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}]}}`
	got := steps(t, body, 5, 11, 101)
	if got[0] || got[1] || got[2] {
		t.Fatalf("crossing happened at 11 while the first branch was false, so nothing fires: %v", got)
	}
	body = `{"symbols":["A"],"condition":{"all":[{"left":{"price":{}},"op":"gt","right":{"value":0}},{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}]}}`
	got = steps(t, body, 5, 11)
	if !got[1] {
		t.Fatalf("expected fire on crossing: %v", got)
	}
}

func TestMissingOperandIsFalseAndResetsCrossing(t *testing.T) {
	r, err := Parse([]byte(`{"symbols":["A"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1min","time_period":3}}}}`))
	if err != nil {
		t.Fatal(err)
	}
	key := r.Indicators[0].Key
	st := r.NewState()
	env := &fakeEnv{ok: true, ind: map[string]float64{}}
	env.price = 5
	if r.Step(env, &st) {
		t.Fatal("no indicator yet")
	}
	env.ind[key] = 10
	env.price = 9
	if r.Step(env, &st) {
		t.Fatal("below")
	}
	env.price = 11
	if !r.Step(env, &st) {
		t.Fatal("should cross")
	}
}

func BenchmarkStepCrossing(b *testing.B) {
	r, _ := Parse([]byte(`{"symbols":["A"],"condition":{"all":[{"left":{"price":{}},"op":"crosses_above","right":{"value":10}},{"left":{"price":{}},"op":"gt","right":{"value":0}}]}}`))
	st := r.NewState()
	env := &fakeEnv{ok: true}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		env.price = float64(i % 20)
		r.Step(env, &st)
	}
}

func TestSymbolsKeepSpellingAndDedupeByKey(t *testing.T) {
	r, err := Parse([]byte(`{"symbols":["eur/usd","EUR/USD","EVAL:mixedCase"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"eur/usd", "EVAL:mixedCase"}; !slices.Equal(r.Symbols, want) {
		t.Fatalf("symbols %q, want %q", r.Symbols, want)
	}
}

func TestIndicatorParams(t *testing.T) {
	rule := func(ind string) string {
		return `{"symbols":["AAPL"],"condition":{"left":{"indicator":` + ind + `},"op":"gt","right":{"value":1}}}`
	}
	bad := map[string]string{
		`{"name":"rsi","interval":"5min","period":7}`:           "period: rsi on intraday intervals takes only time_period",
		`{"name":"sma","interval":"1min","series_type":"high"}`: "series_type: intraday indicators are computed on close",
		`{"name":"sma","interval":"1day","time_period":"20"}`:   `time_period: must be a JSON number: 20, not "20"`,
		`{"name":"ema","interval":"5min","ma_type":"SMA"}`:      "ma_type: ema on intraday intervals takes only time_period",
		`{"name":"sma","interval":"1day","time_period":[1]}`:    "time_period: must be a number or a non-empty string",
		`{"name":"sma","interval":"1day","outputsize":5000}`:    "outputsize: not an indicator parameter",
		`{"name":"sma","interval":"1day","symbol":"MSFT"}`:      "symbol: not an indicator parameter",
		`{"name":"sma","interval":"1day","Time-Period":3}`:      "Time-Period: not an indicator parameter",
	}
	for ind, want := range bad {
		_, err := Parse([]byte(rule(ind)))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: error %v, want it to contain %q", ind, err, want)
		}
	}
	r, err := Parse([]byte(rule(`{"name":"sma","interval":"1day","time_period":20,"series_type":"high"}`)))
	if err != nil {
		t.Fatal(err)
	}
	if ind := r.Indicators[0]; ind.Text["series_type"] != "high" || !strings.Contains(ind.Key, `series_type="high"`) {
		t.Fatalf("daily string params must reach the API and the key: %+v", ind)
	}
	r, err = Parse([]byte(rule(`{"name":"sma","interval":"1min","time_period":20,"series_type":"close"}`)))
	if err != nil {
		t.Fatal("series_type close is the default and fine on the stream:", err)
	}
	if len(r.Indicators[0].Text) != 0 {
		t.Fatalf("series_type close must not change the indicator key: %+v", r.Indicators[0])
	}
}

func TestWrongJSONTypeNamesTheField(t *testing.T) {
	_, err := Parse([]byte(`{"symbols":"AAPL","condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`))
	if err == nil || err.Error() != "symbols: must be an array, got a JSON string" {
		t.Fatalf("error %v", err)
	}
}

func TestEvalSymbolsOnlyInStreamRules(t *testing.T) {
	for _, cond := range []string{
		`{"left":{"indicator":{"name":"sma","interval":"1day"}},"op":"gt","right":{"value":1}}`,
		`{"left":{"field":"statistics.x"},"op":"gt","right":{"value":1}}`,
		`{"left":{"news":{}},"op":"gt","right":{"value":0}}`,
	} {
		_, err := Parse([]byte(`{"symbols":["EVAL:A"],"condition":` + cond + `}`))
		if err == nil || !strings.Contains(err.Error(), "EVAL:") {
			t.Errorf("%s on EVAL:A: %v, want a 400 about EVAL symbols", cond, err)
		}
	}
}

func TestMultiOutputIndicatorNeedsOutput(t *testing.T) {
	_, err := Parse([]byte(`{"symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"stoch","interval":"1day"}},"op":"gt","right":{"value":80}}}`))
	if err == nil || !strings.Contains(err.Error(), "output: required, stoch returns several lines (slow_d, slow_k)") {
		t.Fatalf("stoch without output: %v", err)
	}
	if _, err := Parse([]byte(`{"symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"stoch","interval":"1day","output":"slow_k"}},"op":"gt","right":{"value":80}}}`)); err != nil {
		t.Fatal(err)
	}
}

func TestUnavailableIndicatorKeepsEdgeState(t *testing.T) {
	r, err := Parse([]byte(`{"symbols":["EUR/USD"],"condition":{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}}}`))
	if err != nil {
		t.Fatal(err)
	}
	key := r.Indicators[0].Key
	st := State{Fired: true, Prev: make([]uint8, 0)} // restored after a restart
	warming := &warmEnv{fakeEnv{price: 1, ok: true, ind: map[string]float64{}}}
	if r.Step(warming, &st) || !st.Fired {
		t.Fatal("while rsi warms up the restored Fired=true must stay")
	}
	if r.Step(&fakeEnv{price: 1, ok: true, ind: map[string]float64{key: 25}}, &st) {
		t.Fatal("rsi is still below 30 after the warm-up: no second alert")
	}

	any, err := Parse([]byte(`{"symbols":["EUR/USD"],"condition":{"any":[{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}},{"left":{"price":{}},"op":"gt","right":{"value":2}}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	st = any.NewState()
	if !any.Step(&warmEnv{fakeEnv{price: 3, ok: true, ind: map[string]float64{}}}, &st) {
		t.Fatal("any with a true branch is true even if another branch is unknown")
	}
	if any.Step(&warmEnv{fakeEnv{price: 1, ok: true, ind: map[string]float64{}}}, &st) || !st.Fired {
		t.Fatal("false price and unknown rsi: unknown, state kept")
	}
	// Without a warm-up source (EVAL:) a missing indicator is false: the rule re-arms.
	if any.Step(&fakeEnv{price: 1, ok: true, ind: map[string]float64{}}, &st) || st.Fired {
		t.Fatal("no warm-up coming: the comparison is false and Fired resets")
	}
}

func TestMissingFieldIsFalse(t *testing.T) {
	r, err := Parse([]byte(`{"symbols":["SPY"],"condition":{"any":[{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":0}},{"left":{"price":{}},"op":"gt","right":{"value":2}}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	st := r.NewState()
	if !r.Step(&fakeEnv{price: 3, ok: true}, &st) {
		t.Fatal("price above 2: fires")
	}
	r.Step(&fakeEnv{price: 1, ok: true}, &st)
	if st.Fired {
		t.Fatal("a missing field is false, so the rule re-arms when the price drops")
	}
}

type warmEnv struct{ fakeEnv }

func (*warmEnv) Warming() bool { return true }

func TestIndicatorCatalogue(t *testing.T) {
	ok := []string{
		`{"name":"percent_b","interval":"1day"}`,
		`{"name":"ultosc","interval":"1day","time_period_1":7}`,
		`{"name":"stochrsi","interval":"1day","output":"fast_k"}`,
		`{"name":"bbands","interval":"1day"}`,
	}
	for _, ind := range ok {
		if _, err := Parse([]byte(`{"symbols":["AAPL"],"condition":{"left":{"indicator":` + ind + `},"op":"gt","right":{"value":1}}}`)); err != nil {
			t.Errorf("%s: %v", ind, err)
		}
	}
	bad := map[string]string{
		`{"name":"donchian","interval":"1day"}`:              `unknown indicator "donchian"`,
		`{"name":"stochrsi","interval":"1day","output":"k"}`: `"k" is not a line of stochrsi (expected one of: fast_d, fast_k)`,
	}
	for ind, want := range bad {
		_, err := Parse([]byte(`{"symbols":["AAPL"],"condition":{"left":{"indicator":` + ind + `},"op":"gt","right":{"value":1}}}`))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", ind, err, want)
		}
	}
	r, _ := Parse([]byte(`{"symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"bbands","interval":"5min"}},"op":"gt","right":{"value":1}}}`))
	if r.Indicators[0].Output != "upper_band" {
		t.Fatalf("bbands default line: %q, want upper_band", r.Indicators[0].Output)
	}
}

func TestOutputOfSingleLineIndicatorAndGroupKeys(t *testing.T) {
	for body, want := range map[string]string{
		`{"symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","output":"foo"}},"op":"lt","right":{"value":30}}}`: `"foo" is not a line of rsi`,
		`{"symbols":["AAPL"],"condition":{"all":[{"left":{"price":{}},"op":"gt","right":{"value":1}}],"not":{}}}`:                                `unexpected key "not" in a group`,
	} {
		if _, err := Parse([]byte(body)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", body, err, want)
		}
	}
	if _, err := Parse([]byte(`{"symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","output":"rsi"}},"op":"lt","right":{"value":30}}}`)); err != nil {
		t.Fatalf("naming the only line is fine: %v", err)
	}
}
