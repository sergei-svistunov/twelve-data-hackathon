package daily

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"time"

	"events/app/alert"
	"events/app/backtest"
	"events/app/datasource/twelvedata"
	"events/app/rule"
)

type Config struct {
	// Parallel is how many symbols are refreshed at once. Refreshes running
	// together share /time_series and indicator requests (up to 120 symbols
	// per credit), so it matches the batch size.
	Parallel int
	// CloseDelay is how long after 00:00 UTC the previous day's candle is polled for.
	CloseDelay time.Duration
	// Tick is the scheduler resolution.
	Tick time.Duration
	Now  func() time.Time
	// Credits, when set, is logged with every refresh summary.
	Credits func() twelvedata.BudgetStats
}

// Worker owns the live state of daily rules: one goroutine mutates it, symbol refreshes run in
// background goroutines and hand their snapshots back. A symbol is polled right after 00:00 UTC,
// when its previous day's candle has closed, and again with backoff while the API lags behind.
type Worker struct {
	svc  *Service
	repo *Repository
	log  *slog.Logger
	cfg  Config

	cmds    chan func()
	results chan *job

	symbols  map[string]*symbol
	inflight int
	nextDue  time.Time
	sum      summary
}

type entry struct {
	user string
	rule *rule.Rule
}

type slot struct {
	entry *entry
	state rule.State
	last  string
}

type symbol struct {
	name    string
	slots   map[string]*slot
	due     time.Time
	urgent  bool
	busy    bool
	retries int
	lag     int
}

type job struct {
	symbol string
	inputs map[string]string
	snap   Snapshot
	err    error
}

type summary struct {
	since                              time.Time
	refreshes, evals, alerts, failures int
}

func NewWorker(svc *Service, repo *Repository, log *slog.Logger, cfg Config) *Worker {
	if cfg.Parallel <= 0 {
		cfg.Parallel = twelvedata.MaxBatch
	}
	if cfg.CloseDelay == 0 {
		cfg.CloseDelay = 2 * time.Minute
	}
	if cfg.Tick == 0 {
		cfg.Tick = time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Worker{
		svc: svc, repo: repo, log: log, cfg: cfg,
		cmds: make(chan func(), 1024), results: make(chan *job, cfg.Parallel),
		symbols: map[string]*symbol{},
	}
}

// Load registers the stored daily rules with their persisted progress; call it before Run.
func (w *Worker) Load(ctx context.Context, stored []rule.Stored) error {
	saved, err := w.repo.Load(ctx)
	if err != nil {
		return err
	}
	now := w.cfg.Now()
	yesterday := now.UTC().AddDate(0, 0, -1).Format(dayLayout)
	for _, s := range stored {
		if s.Rule.Mode != rule.Daily {
			continue
		}
		e := &entry{user: s.User, rule: s.Rule}
		for _, name := range s.Rule.Symbols {
			sym := w.symbol(name)
			sl := &slot{entry: e, state: s.Rule.NewState()}
			if sv, ok := saved[slotKey{s.Rule.ID, name}]; ok && len(sv.State.Prev) == s.Rule.Slots() {
				sl.state, sl.last = sv.State, sv.Last
			}
			sym.slots[s.Rule.ID] = sl
			if sl.last == "" || sl.last < yesterday {
				sym.due = now
			} else if sym.due.IsZero() {
				sym.due = w.nextClose(now)
			}
		}
	}
	w.nextDue = now
	return nil
}

func (w *Worker) symbol(name string) *symbol {
	sym, ok := w.symbols[name]
	if !ok {
		sym = &symbol{name: name, slots: map[string]*slot{}}
		w.symbols[name] = sym
	}
	return sym
}

// Add starts evaluating a new daily rule; its symbols are refreshed ahead of background work.
const maxUrgentPerRule = 10

func (w *Worker) Add(user string, r *rule.Rule) {
	w.cmds <- func() {
		e := &entry{user: user, rule: r}
		now := w.cfg.Now()
		for i, name := range r.Symbols {
			sym := w.symbol(name)
			sym.slots[r.ID] = &slot{entry: e, state: r.NewState()}
			sym.due = now
			// Only the first symbols of one rule may spend the interactive credit reserve;
			// the rest refresh at background priority so a huge rule cannot starve backtests.
			if i < maxUrgentPerRule {
				sym.urgent = true
			}
		}
		w.nextDue = now
	}
}

// Remove stops evaluating a rule and drops its progress.
func (w *Worker) Remove(r *rule.Rule) {
	w.cmds <- func() {
		for _, name := range r.Symbols {
			if sym, ok := w.symbols[name]; ok {
				delete(sym.slots, r.ID)
				if len(sym.slots) == 0 && !sym.busy {
					delete(w.symbols, name)
				}
			}
		}
		if err := w.repo.DeleteRule(context.Background(), r.ID); err != nil {
			w.log.Error("daily: delete rule state", "rule", r.ID, "err", err)
		}
	}
}

// Sync returns after the commands sent before it were applied.
func (w *Worker) Sync() {
	done := make(chan struct{})
	w.cmds <- func() { close(done) }
	<-done
}

func (w *Worker) Run(ctx context.Context) {
	tick := time.NewTicker(w.cfg.Tick)
	defer tick.Stop()
	w.sum.since = w.cfg.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case f := <-w.cmds:
			f()
			// A burst of rule creations is applied before dispatching, so it costs one refresh per symbol.
			for len(w.cmds) > 0 {
				(<-w.cmds)()
			}
		case j := <-w.results:
			w.inflight--
			w.apply(ctx, j)
		case <-tick.C:
			w.report()
		}
		w.dispatch(ctx)
	}
}

func (w *Worker) dispatch(ctx context.Context) {
	now := w.cfg.Now()
	if w.inflight >= w.cfg.Parallel || now.Before(w.nextDue) {
		return
	}
	var ready []*symbol
	next := time.Time{}
	for _, sym := range w.symbols {
		switch {
		case sym.busy:
		case !sym.due.After(now):
			ready = append(ready, sym)
		case next.IsZero() || sym.due.Before(next):
			next = sym.due
		}
	}
	sort.Slice(ready, func(i, j int) bool {
		if ready[i].urgent != ready[j].urgent {
			return ready[i].urgent
		}
		return ready[i].due.Before(ready[j].due)
	})
	free := w.cfg.Parallel - w.inflight
	if len(ready) > free {
		next = now
		ready = ready[:free]
	}
	if next.IsZero() {
		next = now.Add(time.Hour)
	}
	w.nextDue = next
	for _, sym := range ready {
		w.start(ctx, sym)
	}
}

func (w *Worker) start(ctx context.Context, sym *symbol) {
	prio := twelvedata.Background
	if sym.urgent {
		prio = twelvedata.Interactive
	}
	sym.busy, sym.urgent = true, false
	w.inflight++
	j := &job{symbol: sym.name, inputs: make(map[string]string, len(sym.slots))}
	pending := make([]Pending, 0, len(sym.slots))
	for id, sl := range sym.slots {
		j.inputs[id] = sl.last
		pending = append(pending, Pending{Rule: sl.entry.rule, Last: sl.last})
	}
	go func() {
		j.snap, j.err = w.svc.Snapshot(twelvedata.WithPriority(ctx, prio), j.symbol, pending)
		select {
		case w.results <- j:
		case <-ctx.Done():
		}
	}()
}

// apply evaluates the rules of a refreshed symbol, commits alerts with the new state, then schedules the next poll.
func (w *Worker) apply(ctx context.Context, j *job) {
	sym := w.symbols[j.symbol]
	if sym == nil {
		return
	}
	sym.busy = false
	if len(sym.slots) == 0 {
		delete(w.symbols, j.symbol)
		return
	}
	now := w.cfg.Now()
	w.sum.refreshes++
	if j.err != nil {
		w.fail(sym, now, j.err)
		return
	}
	sym.retries = 0

	detected := now.UTC()
	rerun := false
	var outs []Outcome
	var slots []*slot
	for id, sl := range sym.slots {
		last, ok := j.inputs[id]
		if !ok || last != sl.last {
			sym.due, rerun = now, true
			continue
		}
		st := rule.State{Fired: sl.state.Fired, Prev: make([]uint8, len(sl.state.Prev))}
		copy(st.Prev, sl.state.Prev)
		newLast, fired := Evaluate(sl.entry.rule, &st, last, &j.snap)
		if newLast == last {
			continue
		}
		o := Outcome{RuleID: id, Symbol: sym.name, State: st, Last: newLast}
		for _, d := range fired {
			o.Alerts = append(o.Alerts, newAlert(sl.entry, sym.name, d, j.snap.Fields, detected))
		}
		outs = append(outs, o)
		slots = append(slots, sl)
	}
	if len(outs) > 0 {
		if err := w.repo.Save(ctx, outs); err != nil {
			w.fail(sym, now, err)
			return
		}
		for i, sl := range slots {
			sl.state, sl.last = outs[i].State, outs[i].Last
			w.sum.evals++
			w.sum.alerts += len(outs[i].Alerts)
		}
	}
	if sym.urgent || rerun {
		w.nextDue = now
		return
	}
	if j.snap.Latest != "" && j.snap.Latest >= expectedLatest(now, j.snap.Weekends) {
		sym.lag = 0
		sym.due = w.nextClose(now)
		w.nextDue = minTime(w.nextDue, sym.due)
		return
	}
	// The API has not published the expected candle yet (or the market was closed): poll again with backoff.
	sym.due = minTime(now.Add(lagDelay(sym.lag)), w.nextClose(now))
	sym.lag++
	w.nextDue = minTime(w.nextDue, sym.due)
}

func (w *Worker) fail(sym *symbol, now time.Time, err error) {
	w.sum.failures++
	var apiErr *twelvedata.APIError
	if errors.As(err, &apiErr) && apiErr.NotFound() {
		w.log.Warn("daily: symbol has no daily data, next try after the next close", "symbol", sym.name, "err", err)
		sym.due = w.nextClose(now)
		return
	}
	if !errors.Is(err, context.Canceled) {
		w.log.Warn("daily: refresh failed", "symbol", sym.name, "retry", sym.retries, "err", err)
	}
	sym.due = now.Add(min(time.Minute<<min(sym.retries, 5), 30*time.Minute))
	sym.retries++
	w.nextDue = minTime(w.nextDue, sym.due)
}

// report logs one line per minute with refresh activity and credit use.
func (w *Worker) report() {
	now := w.cfg.Now()
	if now.Sub(w.sum.since) < time.Minute {
		return
	}
	if w.sum.refreshes > 0 {
		args := []any{"symbols", len(w.symbols), "refreshes", w.sum.refreshes, "evaluated", w.sum.evals,
			"alerts", w.sum.alerts, "failures", w.sum.failures}
		if w.cfg.Credits != nil {
			c := w.cfg.Credits()
			args = append(args, "credits_last_minute", c.LastMinute, "credit_limit", c.Limit,
				"credits_interactive", c.Interactive, "credits_background", c.Background, "rate_limited", c.RateLimited)
		}
		w.log.Info("daily refresh", args...)
	}
	w.sum = summary{since: now}
}

func newAlert(e *entry, sym string, d *backtest.Day, fields map[string]float64, detected time.Time) alert.Alert {
	vals := map[string]any{"price": d.Close}
	for _, ind := range e.rule.Indicators {
		if v, ok := d.Indicators[ind.Key]; ok {
			vals[ind.Key] = v
		}
	}
	for _, f := range e.rule.Fields {
		if v, ok := fields[f.Path]; ok {
			vals[f.Path] = v
		}
	}
	trig, _ := time.Parse(dayLayout, d.Date)
	return alert.Alert{
		ID: alert.NewID(), UserID: e.user, RuleID: e.rule.ID, Symbol: sym,
		TriggeredAt: trig.UTC(), DetectedAt: detected, Values: vals,
	}
}

// nextClose is when the next daily candle is final: the next 00:00 UTC plus CloseDelay.
func (w *Worker) nextClose(now time.Time) time.Time {
	c := now.UTC().Truncate(24 * time.Hour).Add(w.cfg.CloseDelay)
	if !now.Before(c) {
		c = c.Add(24 * time.Hour)
	}
	return c
}

// expectedLatest is the date of the newest candle that should be closed by now: yesterday (UTC), or the
// last weekday before today for symbols that do not trade on weekends. Holidays show up as lag.
func expectedLatest(now time.Time, weekends bool) string {
	d := now.UTC().AddDate(0, 0, -1)
	for !weekends && (d.Weekday() == time.Saturday || d.Weekday() == time.Sunday) {
		d = d.AddDate(0, 0, -1)
	}
	return d.Format(dayLayout)
}

func lagDelay(n int) time.Duration {
	return min(15*time.Minute<<min(n, 4), 4*time.Hour)
}

func minTime(a, b time.Time) time.Time {
	if a.IsZero() || b.Before(a) {
		return b
	}
	return a
}
