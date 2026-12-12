package market

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// Calculator is an indicator computed incrementally from closing prices.
type Calculator interface {
	Push(close float64)
	// Value returns the latest value of the named output ("" for single-output
	// indicators); ok is false until enough closes were pushed.
	Value(output string) (v float64, ok bool)
}

// Params are the indicator parameters as given in a rule.
type Params map[string]float64

func (p Params) period(name string, def int) (int, error) {
	v, ok := p[name]
	if !ok {
		return def, nil
	}
	if v < 1 || v != math.Trunc(v) || v > 5000 {
		return 0, fmt.Errorf("%s: must be an integer between 1 and 5000", name)
	}
	return int(v), nil
}

type spec struct {
	// params are the parameter names the calculator reads.
	params []string
	build  func(p Params) (Calculator, error)
	// span is the number of closes after which seeding effects have died out.
	span func(p Params) int
	// window marks indicators over the last span closes only (no seed): span+1
	// closes give the exact value, more history changes nothing.
	window bool
}

// MaxHistory is the most closed candles kept per (symbol, interval) on the
// stream, so it bounds warm-up and the periods the engine can compute.
const MaxHistory = 500

// registry maps indicator names to constructors. Adding an indicator is one
// Calculator type plus one entry here.
var registry = map[string]spec{
	"sma":    {[]string{"time_period"}, newSMA, timePeriod(9), true},
	"ema":    {[]string{"time_period"}, newEMA, timePeriod(9), false},
	"rsi":    {[]string{"time_period"}, newRSI, timePeriod(14), false},
	"roc":    {[]string{"time_period"}, newROC, timePeriod(9), true},
	"bbands": {[]string{"time_period", "sd"}, newBBands, timePeriod(20), true},
	"macd":   {[]string{"fast_period", "slow_period", "signal_period"}, newMACD, macdSpan, false},
}

func timePeriod(def int) func(Params) int {
	return func(p Params) int {
		n, _ := p.period("time_period", def)
		return n
	}
}

// Supported lists the indicator names the engine can compute.
func Supported() []string {
	names := make([]string, 0, len(registry))
	for k := range registry {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// ParamNames lists the parameters the named calculator reads, nil if unsupported.
func ParamNames(name string) []string { return registry[name].params }

// New builds a calculator for the indicator name.
func New(name string, p Params) (Calculator, error) {
	s, ok := registry[name]
	if !ok {
		return nil, fmt.Errorf("unsupported indicator %q (supported: %s)", name, strings.Join(Supported(), ", "))
	}
	return s.build(p)
}

// CheckHistory reports an indicator whose period needs more closed candles
// than the stream keeps.
func CheckHistory(name string, p Params) error {
	s, ok := registry[name]
	if !ok {
		return nil
	}
	need := s.span(p)
	if s.window {
		need++
	}
	if need > MaxHistory {
		return fmt.Errorf("needs %d closed candles, but at most %d are kept on intraday intervals; use a shorter period or 1day", need, MaxHistory)
	}
	return nil
}

// WarmupSize is how many closed candles to fetch so the indicator matches one
// computed over the full history: span+1 for window indicators, 5*span for
// recursive ones, at least 200 and at most MaxHistory.
func WarmupSize(name string, p Params) int {
	s, ok := registry[name]
	if !ok {
		return 0
	}
	return min(max(s.need(p), 200), MaxHistory)
}

// need is how many closes give the API's value: span+1 for window indicators,
// 5*span for recursive ones (seeding effects have died out by then).
func (s spec) need(p Params) int {
	if s.window {
		return s.span(p) + 1
	}
	return 5 * s.span(p)
}

// Converges reports whether MaxHistory closes are enough to match the API.
func Converges(name string, p Params) bool {
	s, ok := registry[name]
	return ok && s.need(p) <= MaxHistory
}

type ring struct {
	buf   []float64
	i     int
	count int
}

func newRing(n int) ring { return ring{buf: make([]float64, n)} }

func (r *ring) full() bool { return r.count == len(r.buf) }

// push stores v and returns the value it evicted (meaningful only if the ring was full).
func (r *ring) push(v float64) (evicted float64) {
	evicted = r.buf[r.i]
	r.buf[r.i] = v
	r.i++
	if r.i == len(r.buf) {
		r.i = 0
	}
	if r.count < len(r.buf) {
		r.count++
	}
	return evicted
}

// back returns the value pushed k pushes ago (0 is the latest).
func (r *ring) back(k int) float64 {
	i := r.i - 1 - k
	for i < 0 {
		i += len(r.buf)
	}
	return r.buf[i]
}

func (r *ring) sum() float64 {
	s := 0.0
	for _, v := range r.buf[:r.count] {
		s += v
	}
	return s
}
