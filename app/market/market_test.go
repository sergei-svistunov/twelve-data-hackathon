package market

import (
	"math"
	"testing"
)

func near(a, b float64) bool { return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b)) }

type step struct {
	close  float64
	output string
	want   float64
	ok     bool
}

func TestCalculators(t *testing.T) {
	cases := []struct {
		name   string
		params Params
		steps  []step
	}{
		{"sma", Params{"time_period": 3}, []step{
			{1, "", 0, false}, {2, "", 0, false}, {3, "", 2, true}, {4, "", 3, true}, {5, "", 4, true},
		}},
		{"ema", Params{"time_period": 3}, []step{
			{1, "", 0, false}, {2, "", 0, false}, {3, "", 2, true}, {4, "", 3, true}, {5, "", 4, true},
		}},
		{"rsi", Params{"time_period": 2}, []step{
			{10, "", 0, false}, {11, "", 0, false}, {10.5, "", 100 * 0.5 / 0.75, true}, {11.5, "", 100 * 0.75 / 0.875, true},
		}},
		{"rsi", Params{"time_period": 2}, []step{
			{5, "", 0, false}, {5, "", 0, false}, {5, "", 0, true},
		}},
		{"roc", Params{"time_period": 2}, []step{
			{10, "", 0, false}, {11, "", 0, false}, {12, "", 20, true}, {9, "", (9.0 - 11) / 11 * 100, true},
		}},
		{"bbands", Params{"time_period": 2, "sd": 2}, []step{
			{1, "upper_band", 0, false}, {3, "upper_band", 4, true}, {3, "middle_band", 3, true}, {3, "lower_band", 3, true},
		}},
		{"bbands", Params{"time_period": 2}, []step{
			{1, "lower_band", 0, false}, {3, "lower_band", 0, true},
		}},
		{"macd", Params{"fast_period": 2, "slow_period": 3, "signal_period": 2}, []step{
			{1, "macd", 0, false}, {2, "macd", 0, false}, {3, "macd", 0.5, true},
			{4, "macd_signal", 0.5, true}, {5, "macd_hist", 0, true},
		}},
	}
	for _, tc := range cases {
		c, err := New(tc.name, tc.params)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		for i, s := range tc.steps {
			c.Push(s.close)
			got, ok := c.Value(s.output)
			if ok != s.ok || (ok && !near(got, s.want)) {
				t.Fatalf("%s step %d: got (%v, %v), want (%v, %v)", tc.name, i, got, ok, s.want, s.ok)
			}
		}
	}
}

func TestMACDSignalNotReadyUntilSeeded(t *testing.T) {
	c, _ := New("macd", Params{"fast_period": 2, "slow_period": 3, "signal_period": 2})
	for i := 1; i <= 3; i++ {
		c.Push(float64(i))
	}
	if _, ok := c.Value("macd_signal"); ok {
		t.Fatal("signal must need slow+signal-1 closes")
	}
}

func TestSMAMatchesNaiveOverLongRun(t *testing.T) {
	c, _ := New("sma", Params{"time_period": 7})
	var xs []float64
	x := 100.0
	for i := 0; i < 1000; i++ {
		x += math.Sin(float64(i)) * 3
		xs = append(xs, x)
		c.Push(x)
		if i >= 6 {
			var s float64
			for _, v := range xs[i-6:] {
				s += v
			}
			if got, _ := c.Value(""); !near(got, s/7) {
				t.Fatalf("i=%d got %v want %v", i, got, s/7)
			}
		}
	}
}

func TestNewRejectsBadParams(t *testing.T) {
	for _, tc := range []struct {
		name string
		p    Params
	}{
		{"nope", nil},
		{"sma", Params{"time_period": 0}},
		{"sma", Params{"time_period": 2.5}},
		{"bbands", Params{"sd": -1}},
		{"macd", Params{"fast_period": 26, "slow_period": 12}},
	} {
		if _, err := New(tc.name, tc.p); err == nil {
			t.Errorf("%s %v: want error", tc.name, tc.p)
		}
	}
}

func TestWarmupSize(t *testing.T) {
	if got := WarmupSize("sma", Params{"time_period": 9}); got != 200 {
		t.Errorf("sma9: %d", got)
	}
	if got := WarmupSize("sma", Params{"time_period": 300}); got != 301 {
		t.Errorf("sma300 needs exactly 301 closes: %d", got)
	}
	if got := WarmupSize("rsi", Params{"time_period": 60}); got != 300 {
		t.Errorf("rsi60: %d", got)
	}
	if got := WarmupSize("ema", Params{"time_period": 200}); got != MaxHistory {
		t.Errorf("ema200 is capped at the kept history: %d", got)
	}
	if CheckHistory("sma", Params{"time_period": 499}) != nil || CheckHistory("sma", Params{"time_period": 500}) == nil {
		t.Error("sma fits while period+1 <= MaxHistory")
	}
	if got := WarmupSize("macd", Params{}); got != 200 {
		t.Errorf("macd: %d", got)
	}
}

func TestBuilder(t *testing.T) {
	b := NewBuilder(60)
	steps := []struct {
		ts     int64
		price  float64
		closed *Candle
	}{
		{125, 10, nil},
		{130, 12, nil},
		{179, 9, nil},
		{180, 11, &Candle{TS: 120, Open: 10, High: 12, Low: 9, Close: 9}},
		{100, 50, nil},
		{400, 7, &Candle{TS: 180, Open: 11, High: 11, Low: 11, Close: 11}},
	}
	for i, s := range steps {
		got, ok := b.Update(s.ts, s.price)
		if ok != (s.closed != nil) || (ok && got != *s.closed) {
			t.Fatalf("step %d: got (%+v, %v), want %+v", i, got, ok, s.closed)
		}
	}
	if c, _ := b.Open(); c != (Candle{TS: 360, Open: 7, High: 7, Low: 7, Close: 7}) {
		t.Fatalf("open: %+v", c)
	}
}

func TestBuilderAlignment(t *testing.T) {
	for _, tc := range []struct {
		secs, ts, want int64
	}{
		{3600, 1_800_003_599, 1_800_000_000 - 1_800_000_000%3600},
		{14400, 1_800_000_000, 1_800_000_000 - 1_800_000_000%14400},
	} {
		b := NewBuilder(tc.secs)
		b.Update(tc.ts, 1)
		if c, _ := b.Open(); c.TS != tc.want || c.TS%tc.secs != 0 {
			t.Errorf("secs %d: bucket %d, want %d", tc.secs, c.TS, tc.want)
		}
	}
}

func BenchmarkBuilderUpdate(b *testing.B) {
	bl := NewBuilder(60)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		bl.Update(int64(i), float64(i&15))
	}
}

func BenchmarkPush(b *testing.B) {
	for _, tc := range []struct {
		name string
		p    Params
	}{
		{"sma", nil}, {"ema", nil}, {"rsi", nil}, {"roc", nil}, {"bbands", nil}, {"macd", nil},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c, _ := New(tc.name, tc.p)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				c.Push(float64(i & 63))
				c.Value("")
			}
		})
	}
}

func TestBuilderAlignsToTheAPIGrid(t *testing.T) {
	b := NewBuilder(3600)
	at := func(h, m int) int64 { return int64(h*3600 + m*60) }
	b.Update(at(20, 5), 1)
	if !b.Align(at(18, 30), at(20, 5)) {
		t.Fatal("a :30 grid differs from the UTC one")
	}
	if c, _ := b.Open(); c.TS != at(19, 30) {
		t.Fatalf("open candle at %d, want re-keyed to 19:30", c.TS)
	}
	if _, closed := b.Update(at(20, 29), 2); closed {
		t.Fatal("20:29 is still in the 19:30 candle")
	}
	c, closed := b.Update(at(20, 30), 3)
	if !closed || c.TS != at(19, 30) || c.Close != 2 {
		t.Fatalf("closed %v %+v: want the 19:30 candle closing at 2", closed, c)
	}
	if b.Align(at(10, 30), at(20, 30)) {
		t.Fatal("same grid: no change")
	}
}
