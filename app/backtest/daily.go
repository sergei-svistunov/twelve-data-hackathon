// Package backtest replays rules over daily candles. The daily Env and Replay are
// the same state machine a live daily-rule worker steps on each new closed candle.
package backtest

import (
	"math"
	"strconv"
	"strings"

	"events/app/rule"
)

// Day is one closed daily candle with the API's indicator values of that day, keyed by rule.Indicator.Key.
type Day struct {
	Date       string
	Close      float64
	Indicators map[string]float64
}

// DayEnv is the rule.Env of one symbol on one day. Fields maps a field path to its current value; a missing path is unavailable.
type DayEnv struct {
	Day    *Day
	Fields map[string]float64
}

func (e DayEnv) Price() (float64, bool) { return e.Day.Close, true }

func (e DayEnv) Indicator(ind *rule.Indicator) (float64, bool) {
	v, ok := e.Day.Indicators[ind.Key]
	return v, ok
}

func (e DayEnv) Field(path string) (float64, bool) {
	v, ok := e.Fields[path]
	return v, ok
}

// Replay steps the rule through days, oldest first, and returns the days on which it fired.
// The first seed days only prime the edge state: crossings need the previous candle, and a
// condition that is already true before the window must not fire on its first day.
func Replay(r *rule.Rule, days []Day, fields map[string]float64, seed int) []*Day {
	st := r.NewState()
	var fired []*Day
	for i := range days {
		if r.Step(DayEnv{Day: &days[i], Fields: fields}, &st) && i >= seed {
			fired = append(fired, &days[i])
		}
	}
	return fired
}

// fieldValue resolves an operand path "<endpoint>.<path in its response>". The
// README writes statistics fields without the response's own top-level key
// (statistics.valuations_metrics.trailing_pe, while the response nests them under
// "statistics"), so a path that misses is also tried with the endpoint as its first key.
func fieldValue(doc any, full string) (float64, bool) {
	_, path, _ := strings.Cut(full, ".")
	if v, ok := resolveField(doc, path); ok {
		return v, true
	}
	return resolveField(doc, full)
}

// resolveField walks a decoded JSON document along a dotted path; numeric segments index arrays.
func resolveField(doc any, path string) (float64, bool) {
	for path != "" {
		seg, rest, _ := strings.Cut(path, ".")
		path = rest
		switch v := doc.(type) {
		case map[string]any:
			doc = v[seg]
		case []any:
			i, err := strconv.Atoi(seg)
			if err != nil || i < 0 || i >= len(v) {
				return 0, false
			}
			doc = v[i]
		default:
			return 0, false
		}
	}
	switch v := doc.(type) {
	case float64:
		return v, true
	case string:
		f, err := strconv.ParseFloat(v, 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	}
	return 0, false
}
