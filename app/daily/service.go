// Package daily evaluates daily rules live: once per new closed daily candle of each symbol,
// with one /time_series call per symbol shared by every rule on it.
package daily

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sort"
	"time"

	"events/app/backtest"
	"events/app/datasource/twelvedata"
	"events/app/market"
	"events/app/rule"
)

const (
	dayLayout     = "2006-01-02"
	dailyInterval = "1day"
)

// Pending is a rule to bring up to date on a symbol; Last is the date of its last evaluated candle, "" if none.
type Pending struct {
	Rule *rule.Rule
	Last string
}

// Snapshot is what a symbol's rules need to be evaluated up to the latest closed candle.
type Snapshot struct {
	// Latest is the date of the latest closed candle, "" when the symbol has none.
	Latest string
	// Weekends is set when the symbol has candles on Saturdays or Sundays (crypto, forex).
	Weekends bool
	// Days are the closed days from the earliest one a pending rule needs, oldest first.
	Days   []backtest.Day
	Fields map[string]float64
}

// Service fetches market data for one symbol; it keeps no state.
type Service struct {
	data backtest.Data
	now  func() time.Time
}

func NewService(data backtest.Data, now func() time.Time) *Service {
	if now == nil {
		now = time.Now
	}
	return &Service{data: data, now: now}
}

// local reports whether the indicator is computed from the daily closes instead of an extra API call: the
// engine's calculators match the API (TA-Lib formulas over a long enough history) to within 0.0005% on daily candles.
func local(ind *rule.Indicator) bool {
	allowed := market.ParamNames(ind.Name)
	if allowed == nil || ind.Interval != dailyInterval || len(ind.Text) > 0 {
		return false
	}
	for k := range ind.Params {
		if !slices.Contains(allowed, k) {
			return false
		}
	}
	if !market.Converges(ind.Name, market.Params(ind.Params)) {
		return false
	}
	_, err := market.New(ind.Name, market.Params(ind.Params))
	return err == nil
}

// sizeFor rounds a candle count up to the backtest's request sizes, so that responses are shared through the client cache.
func sizeFor(n int) int {
	need := n + 3
	for _, s := range [...]int{50, 100, 200, 400, 800} {
		if need <= s {
			return s
		}
	}
	return 5000
}

// Snapshot fetches the symbol's closed daily candles and, for the rules with candles they have not seen,
// their indicator values and fields. Rules already up to date cost nothing beyond the one /time_series call.
func (s *Service) Snapshot(ctx context.Context, sym string, rules []Pending) (Snapshot, error) {
	size := sizeFor(2)
	for _, p := range rules {
		for _, ind := range p.Rule.Indicators {
			if local(ind) {
				size = max(size, sizeFor(market.WarmupSize(ind.Name, market.Params(ind.Params))))
			}
		}
	}
	candles, err := s.data.TimeSeries(ctx, sym, dailyInterval, size)
	if err != nil {
		return Snapshot{}, err
	}
	today := s.now().UTC().Format(dayLayout)
	n := len(candles)
	for n > 0 && day(candles[n-1].Date) >= today {
		n--
	}
	closed := candles[:n]
	snap := Snapshot{Weekends: hasWeekend(closed)}
	if n == 0 {
		return snap, nil
	}
	snap.Latest = day(closed[n-1].Date)

	from := n
	var due []*rule.Rule
	for _, p := range rules {
		if p.Last != "" && p.Last >= snap.Latest {
			continue
		}
		due = append(due, p.Rule)
		i := max(0, n-2)
		if p.Last != "" {
			i = sort.Search(n, func(k int) bool { return day(closed[k].Date) > p.Last })
		}
		from = min(from, i)
	}
	if len(due) == 0 {
		return snap, nil
	}
	days := make([]backtest.Day, n-from)
	for i := range days {
		c := closed[from+i]
		days[i] = backtest.Day{Date: day(c.Date), Close: c.Close, Indicators: map[string]float64{}}
	}
	seen := map[string]bool{}
	var fields []rule.Field
	for _, r := range due {
		for _, ind := range r.Indicators {
			if seen[ind.Key] {
				continue
			}
			seen[ind.Key] = true
			if local(ind) {
				computeLocal(ind, closed, from, days)
			} else if err := s.remote(ctx, sym, ind, days); err != nil {
				return Snapshot{}, err
			}
		}
		fields = append(fields, r.Fields...)
	}
	if snap.Fields, err = backtest.Fields(ctx, s.data, fields, sym); err != nil {
		return Snapshot{}, err
	}
	snap.Days = days
	return snap, nil
}

func computeLocal(ind *rule.Indicator, closed []twelvedata.Candle, from int, days []backtest.Day) {
	calc, err := market.New(ind.Name, market.Params(ind.Params))
	if err != nil {
		return
	}
	for i, c := range closed {
		calc.Push(c.Close)
		if i < from {
			continue
		}
		if v, ok := calc.Value(ind.Output); ok {
			days[i-from].Indicators[ind.Key] = v
		}
	}
}

// remote takes indicator values from the API. A daily indicator matches candles by date; a weekly or
// monthly one gives each day the value of the latest period that started on or before it.
func (s *Service) remote(ctx context.Context, sym string, ind *rule.Indicator, days []backtest.Day) error {
	spec := twelvedata.IndicatorSpec{Name: ind.Name, Interval: ind.Interval, Output: ind.Output, Params: ind.Params, Text: ind.Text}
	points, err := s.data.Indicator(ctx, sym, spec, sizeFor(len(days)))
	if err != nil {
		var apiErr *twelvedata.APIError
		if errors.As(err, &apiErr) && apiErr.NotFound() {
			return nil
		}
		// A rule without the output of a multi-output indicator: only that
		// indicator is unavailable, other rules on the symbol still run.
		var outErr *twelvedata.OutputError
		if errors.As(err, &outErr) {
			slog.Warn("daily indicator has no such output; comparisons with it are false", "symbol", sym, "indicator", ind.Key, "err", outErr)
			return nil
		}
		return err
	}
	j := 0
	for i := range days {
		d := &days[i]
		if ind.Interval == dailyInterval {
			k := sort.Search(len(points), func(k int) bool { return day(points[k].Date) >= d.Date })
			if k < len(points) && day(points[k].Date) == d.Date {
				d.Indicators[ind.Key] = points[k].Value
			}
			continue
		}
		for j < len(points) && day(points[j].Date) <= d.Date {
			j++
		}
		if j > 0 {
			d.Indicators[ind.Key] = points[j-1].Value
		}
	}
	return nil
}

// Evaluate steps one (rule, symbol) through the days of snap it has not seen and returns the new last date
// and the days it fired on. A rule never evaluated before gets its crossing memory from the previous candle
// and is then evaluated on the latest candle as if it had been false: a condition already true fires once.
func Evaluate(r *rule.Rule, st *rule.State, last string, snap *Snapshot) (string, []*backtest.Day) {
	days := snap.Days
	if len(days) == 0 {
		return last, nil
	}
	env := func(d *backtest.Day) backtest.DayEnv { return backtest.DayEnv{Day: d, Fields: snap.Fields} }
	var fired []*backtest.Day
	if last == "" {
		n := len(days)
		if n >= 2 {
			r.Step(env(&days[n-2]), st)
		}
		st.Fired = false
		if r.Step(env(&days[n-1]), st) {
			fired = append(fired, &days[n-1])
		}
		return days[n-1].Date, fired
	}
	for i := range days {
		if days[i].Date <= last {
			continue
		}
		if r.Step(env(&days[i]), st) {
			fired = append(fired, &days[i])
		}
		last = days[i].Date
	}
	return last, fired
}

func hasWeekend(candles []twelvedata.Candle) bool {
	for i := len(candles) - 1; i >= 0 && i >= len(candles)-14; i-- {
		t, err := time.Parse(dayLayout, day(candles[i].Date))
		if err == nil && (t.Weekday() == time.Saturday || t.Weekday() == time.Sunday) {
			return true
		}
	}
	return false
}

func day(s string) string {
	if len(s) > len(dayLayout) {
		return s[:len(dayLayout)]
	}
	return s
}
