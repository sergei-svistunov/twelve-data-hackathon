package backtest

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"events/app/datasource/twelvedata"
	"events/app/rule"
)

const (
	DefaultDays = 30
	MaxDays     = 365

	// maxParallel symbols run together so their requests share one batch.
	maxParallel = twelvedata.MaxBatch
	dayLayout   = "2006-01-02"
	dailyIntvl  = "1day"
)

// Data is the market data a backtest needs; *twelvedata.Client implements it.
type Data interface {
	TimeSeries(ctx context.Context, symbol, interval string, outputsize int) ([]twelvedata.Candle, error)
	Indicator(ctx context.Context, symbol string, spec twelvedata.IndicatorSpec, outputsize int) ([]twelvedata.Point, error)
	Fundamental(ctx context.Context, endpoint, symbol string) (any, error)
}

type RuleSource interface {
	Get(ctx context.Context, user, id string) (*rule.Rule, error)
}

// RequestError is a backtest the caller can fix (unsupported rule, symbol unknown to the data provider).
type RequestError struct{ Msg string }

func (e *RequestError) Error() string { return e.Msg }

type Alert struct {
	Symbol      string
	TriggeredAt string
	Values      map[string]any
}

type Service struct {
	rules RuleSource
	data  Data
	now   func() time.Time
}

func NewService(rules RuleSource, data Data) *Service {
	return &Service{rules: rules, data: data, now: time.Now}
}

// Run backtests a stored rule over the last days closed daily candles of each of its symbols.
func (s *Service) Run(ctx context.Context, user, ruleID string, days int) ([]Alert, error) {
	r, err := s.rules.Get(ctx, user, ruleID)
	if err != nil {
		return nil, err
	}
	return s.Backtest(ctx, r, days)
}

func (s *Service) Backtest(ctx context.Context, r *rule.Rule, days int) ([]Alert, error) {
	if err := checkSupported(r); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		firstErr error
		alerts   []Alert
		sem      = make(chan struct{}, maxParallel)
	)
	today := s.now().UTC().Format(dayLayout)
	for _, sym := range r.Symbols {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			got, err := s.symbol(ctx, r, sym, days, today)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				return
			}
			alerts = append(alerts, got...)
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	sort.Slice(alerts, func(i, j int) bool {
		if alerts[i].TriggeredAt != alerts[j].TriggeredAt {
			return alerts[i].TriggeredAt < alerts[j].TriggeredAt
		}
		return alerts[i].Symbol < alerts[j].Symbol
	})
	return alerts, nil
}

func checkSupported(r *rule.Rule) error {
	if r.Mode == rule.News {
		return &RequestError{"a news rule fires on news items published after it was created and cannot be backtested"}
	}
	for _, ind := range r.Indicators {
		if ind.Interval != dailyIntvl {
			return &RequestError{fmt.Sprintf("backtest runs on daily candles: indicator %s with interval %q cannot be backtested, use interval %q", ind.Name, ind.Interval, dailyIntvl)}
		}
	}
	return nil
}

// symbol fetches the data of one symbol and replays the rule on it.
func (s *Service) symbol(ctx context.Context, r *rule.Rule, sym string, days int, today string) ([]Alert, error) {
	size := outputSize(days)
	candles, err := s.data.TimeSeries(ctx, sym, dailyIntvl, size)
	if err != nil {
		return nil, wrapData(sym, err)
	}
	// The candle of today (UTC) is still open.
	closed := candles
	for len(closed) > 0 && date(closed[len(closed)-1].Date) >= today {
		closed = closed[:len(closed)-1]
	}
	if len(closed) == 0 {
		return nil, nil
	}
	seed := 1
	if len(closed) <= days {
		seed = 0
	}
	closed = closed[max(0, len(closed)-days-1):]

	series := make([]Day, len(closed))
	byDate := make(map[string]int, len(closed))
	for i, c := range closed {
		d := date(c.Date)
		series[i] = Day{Date: d, Close: c.Close, Indicators: make(map[string]float64, len(r.Indicators))}
		byDate[d] = i
	}
	for _, ind := range r.Indicators {
		spec := twelvedata.IndicatorSpec{Name: ind.Name, Interval: ind.Interval, Output: ind.Output, Params: ind.Params, Text: ind.Text}
		points, err := s.data.Indicator(ctx, sym, spec, size)
		if err != nil {
			return nil, wrapData(sym, err)
		}
		for _, p := range points {
			if i, ok := byDate[date(p.Date)]; ok {
				series[i].Indicators[ind.Key] = p.Value
			}
		}
	}
	fields, err := Fields(ctx, s.data, r.Fields, sym)
	if err != nil {
		return nil, err
	}

	fired := Replay(r, series, fields, seed)
	out := make([]Alert, len(fired))
	for i, d := range fired {
		out[i] = Alert{Symbol: sym, TriggeredAt: d.Date, Values: map[string]any{"price": d.Close}}
	}
	return out, nil
}

// Fields resolves field operands for one symbol. Data the provider does not have
// for the symbol leaves the path unavailable, which makes every comparison with it false.
func Fields(ctx context.Context, data Data, fields []rule.Field, sym string) (map[string]float64, error) {
	if len(fields) == 0 {
		return nil, nil
	}
	out := make(map[string]float64, len(fields))
	missing := map[string]bool{}
	for _, f := range fields {
		if _, done := out[f.Path]; done || missing[f.Endpoint()] {
			continue
		}
		doc, err := data.Fundamental(ctx, f.Endpoint(), sym)
		if err != nil {
			var apiErr *twelvedata.APIError
			if errors.As(err, &apiErr) && apiErr.NotFound() {
				missing[f.Endpoint()] = true
				continue
			}
			return nil, wrapData(sym, err)
		}
		_, path, _ := strings.Cut(f.Path, ".")
		if v, ok := resolveField(doc, path); ok {
			out[f.Path] = v
		}
	}
	return out, nil
}

func wrapData(sym string, err error) error {
	var apiErr *twelvedata.APIError
	if errors.As(err, &apiErr) && apiErr.NotFound() {
		return &RequestError{fmt.Sprintf("symbol %s: %s", sym, apiErr.Message)}
	}
	var outErr *twelvedata.OutputError
	if errors.As(err, &outErr) {
		return &RequestError{"condition: indicator " + outErr.Msg}
	}
	return fmt.Errorf("symbol %s: %w", sym, err)
}

func date(s string) string {
	if len(s) > len(dayLayout) {
		return s[:len(dayLayout)]
	}
	return s
}

// outputSize asks for the window plus the seed day, a possibly open candle and some slack, rounded up to
// a few fixed sizes so that nearby requests share cached responses (credits are per request, not per row).
func outputSize(days int) int {
	need := days + 3
	for _, n := range [...]int{50, 100, 200, 400, 800} {
		if need <= n {
			return n
		}
	}
	return 5000
}
