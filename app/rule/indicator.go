package rule

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"events/app/market"
)

type Indicator struct {
	Name     string
	Interval string
	Output   string
	Params   map[string]float64
	// Text holds string parameters such as ma_type, passed to the API as given.
	Text map[string]string
	Key  string
}

func (i *Indicator) Eval(env Env) (float64, bool) { return env.Indicator(i) }

func (i *Indicator) Period() int {
	if p, ok := i.Params["time_period"]; ok {
		return int(p)
	}
	return 0
}

// Daily reports whether the indicator is computed on daily or longer candles.
func (i *Indicator) Daily() bool {
	return Intervals[i.Interval].Seconds >= 86400
}

type IntervalInfo struct {
	Seconds int64
}

// Intervals are the Twelve Data candle sizes the engine accepts.
var Intervals = map[string]IntervalInfo{
	"1min": {60}, "5min": {300}, "15min": {900}, "30min": {1800}, "45min": {2700},
	"1h": {3600}, "2h": {7200}, "4h": {14400},
	"1day": {86400}, "1week": {7 * 86400}, "1month": {30 * 86400},
}

func intervalList() string {
	type kv struct {
		k string
		s int64
	}
	all := make([]kv, 0, len(Intervals))
	for k, v := range Intervals {
		all = append(all, kv{k, v.Seconds})
	}
	sort.Slice(all, func(a, b int) bool { return all[a].s < all[b].s })
	names := make([]string, len(all))
	for i, e := range all {
		names[i] = e.k
	}
	return strings.Join(names, ", ")
}

// StreamIndicators are the ones the engine computes itself from ticks.
var StreamIndicators = toSet(market.Supported()...)

var defaultParams = map[string]map[string]float64{
	"sma":    {"time_period": 9},
	"ema":    {"time_period": 9},
	"rsi":    {"time_period": 14},
	"roc":    {"time_period": 9},
	"bbands": {"time_period": 20, "sd": 2},
	"macd":   {"fast_period": 12, "slow_period": 26, "signal_period": 9},
}

// defaultOutput is the first line of the API response, as the task specifies.
var defaultOutput = map[string]string{"macd": "macd", "bbands": "upper_band"}

// apiName accepts a Twelve Data parameter name: lower-case letters, digits and
// underscores, starting with a letter (time_period_1). It becomes a query key,
// so nothing else passes.
func apiName(s string) bool {
	if s == "" || len(s) > 64 || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for _, c := range s {
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

// reservedParams are request keys the engine sets itself on API calls.
var reservedParams = toSet("symbol", "interval", "outputsize", "apikey", "format", "timezone", "start_date",
	"end_date", "date", "order", "dp", "prepost", "delimiter", "include_ohlc", "exchange", "mic_code", "country", "type")

func toSet(s ...string) map[string]bool {
	m := make(map[string]bool, len(s))
	for _, v := range s {
		m[v] = true
	}
	return m
}

func parseIndicator(raw json.RawMessage, path string) (Operand, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("%s: must be an object like {\"name\":\"rsi\",\"interval\":\"5min\",\"time_period\":14}", path)
	}
	ind := &Indicator{Params: map[string]float64{}}
	var nameRaw, intervalRaw json.RawMessage
	var ok bool
	if nameRaw, ok = obj["name"]; !ok {
		return nil, fmt.Errorf("%s.name: required (e.g. \"rsi\")", path)
	}
	if err := json.Unmarshal(nameRaw, &ind.Name); err != nil || ind.Name == "" {
		return nil, fmt.Errorf("%s.name: must be a non-empty string", path)
	}
	ind.Name = strings.ToLower(ind.Name)
	if _, ok := apiIndicators[ind.Name]; !ok {
		return nil, fmt.Errorf("%s.name: unknown indicator %q (any Twelve Data indicator, e.g. rsi, sma, percent_b)", path, ind.Name)
	}
	if intervalRaw, ok = obj["interval"]; !ok {
		return nil, fmt.Errorf("%s.interval: required (one of: %s)", path, intervalList())
	}
	if err := json.Unmarshal(intervalRaw, &ind.Interval); err != nil {
		return nil, fmt.Errorf("%s.interval: must be a string (one of: %s)", path, intervalList())
	}
	if _, ok := Intervals[ind.Interval]; !ok {
		return nil, fmt.Errorf("%s.interval: unsupported interval %q (supported: %s)", path, ind.Interval, intervalList())
	}
	for k, v := range defaultParams[ind.Name] {
		ind.Params[k] = v
	}
	for k, v := range obj {
		switch k {
		case "name", "interval":
		case "output":
			if err := json.Unmarshal(v, &ind.Output); err != nil {
				return nil, fmt.Errorf("%s.output: must be a string", path)
			}
		default:
			if reservedParams[k] || !apiName(k) {
				return nil, fmt.Errorf("%s.%s: not an indicator parameter (parameters are lower-case names like time_period; symbol, interval, outputsize and other request keys are set by the engine)", path, k)
			}
			var f float64
			if err := json.Unmarshal(v, &f); err == nil {
				ind.Params[k] = f
				continue
			}
			var s string
			if json.Unmarshal(v, &s) != nil || s == "" {
				return nil, fmt.Errorf("%s.%s: must be a number or a non-empty string", path, k)
			}
			if _, err := strconv.ParseFloat(s, 64); err == nil {
				return nil, fmt.Errorf("%s.%s: must be a JSON number: %s, not %q", path, k, s, s)
			}
			// close is the API default and the only series the stream builds.
			if k == "series_type" && strings.EqualFold(s, "close") {
				continue
			}
			if ind.Text == nil {
				ind.Text = map[string]string{}
			}
			ind.Text[k] = s
		}
	}
	if p, ok := ind.Params["time_period"]; ok && (p < 1 || p != math.Trunc(p) || p > 5000) {
		return nil, fmt.Errorf("%s.time_period: must be an integer between 1 and 5000", path)
	}
	if StreamIndicators[ind.Name] && !ind.Daily() {
		if err := streamParams(ind, path); err != nil {
			return nil, err
		}
		if err := market.CheckHistory(ind.Name, market.Params(ind.Params)); err != nil {
			return nil, fmt.Errorf("%s: %s %v", path, ind.Name, err)
		}
		if _, err := market.New(ind.Name, market.Params(ind.Params)); err != nil {
			return nil, fmt.Errorf("%s.%v", path, err)
		}
	}
	switch outs := apiIndicators[ind.Name]; {
	case len(outs) == 1:
		// One line: output may name it (or the indicator), nothing else.
		if ind.Output != "" && ind.Output != outs[0] && ind.Output != ind.Name {
			return nil, fmt.Errorf("%s.output: %q is not a line of %s, which has one line (%s); omit output", path, ind.Output, ind.Name, outs[0])
		}
		ind.Output = ""
	case len(outs) > 1:
		if ind.Output == "" {
			ind.Output = defaultOutput[ind.Name]
		}
		if ind.Output == "" {
			return nil, fmt.Errorf("%s.output: required, %s returns several lines (%s)", path, ind.Name, strings.Join(outs, ", "))
		}
		if !slices.Contains(outs, ind.Output) {
			return nil, fmt.Errorf("%s.output: %q is not a line of %s (expected one of: %s)", path, ind.Output, ind.Name, strings.Join(outs, ", "))
		}
	}
	ind.Key = indicatorKey(ind)
	return ind, nil
}

func indicatorKey(i *Indicator) string {
	var b bytes.Buffer
	b.WriteString(i.Name)
	b.WriteByte('|')
	b.WriteString(i.Interval)
	b.WriteByte('|')
	b.WriteString(i.Output)
	keys := make([]string, 0, len(i.Params))
	for k := range i.Params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		b.WriteByte('|')
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(strconv.FormatFloat(i.Params[k], 'g', -1, 64))
	}
	keys = keys[:0]
	for k := range i.Text {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		b.WriteByte('|')
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(strconv.Quote(i.Text[k]))
	}
	return b.String()
}

// streamParams rejects parameters the engine's own calculators would ignore,
// so a stream rule never silently runs on other settings than requested.
func streamParams(ind *Indicator, path string) error {
	names := market.ParamNames(ind.Name)
	for k := range ind.Params {
		if !slices.Contains(names, k) {
			return fmt.Errorf("%s.%s: %s on intraday intervals takes only %s", path, k, ind.Name, strings.Join(names, ", "))
		}
	}
	for k, v := range ind.Text {
		if k == "series_type" {
			return fmt.Errorf("%s.series_type: intraday indicators are computed on close; %q is available on 1day", path, v)
		}
		return fmt.Errorf("%s.%s: %s on intraday intervals takes only %s", path, k, ind.Name, strings.Join(names, ", "))
	}
	return nil
}
