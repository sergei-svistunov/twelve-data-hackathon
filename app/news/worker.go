package news

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"time"

	"events/app/daily"
	"events/app/datasource/twelvedata"
	"events/app/rule"
)

// Source serves the news of a symbol in pages from 1, newest first; *twelvedata.Client implements it.
type Source interface {
	PressReleases(ctx context.Context, symbol string, page int) ([]twelvedata.NewsItem, error)
}

// Market supplies the latest daily candle and fundamentals for news rules that compare them; *daily.Service implements it.
type Market interface {
	Snapshot(ctx context.Context, sym string, rules []daily.Pending) (daily.Snapshot, error)
}

type Config struct {
	// Rate caps polls per minute. /press_releases does not batch, so news is
	// the main consumer of the background share; batched daily refreshes and
	// warm-ups need few credits of the rest.
	Rate int
	// MinInterval is the shortest time between two polls of one symbol.
	MinInterval time.Duration
	// Parallel is how many polls run at once.
	Parallel int
	// Tick is the scheduler resolution.
	Tick time.Duration
	Now  func() time.Time
}

// Worker owns the live state of news rules: one goroutine mutates it, polls run in background
// goroutines and hand their results back. Every symbol is polled once per interval, which grows
// with the number of symbols so that polling never exceeds Rate credits per minute.
type Worker struct {
	src    Source
	market Market
	repo   *Repository
	log    *slog.Logger
	cfg    Config
	gap    time.Duration

	cmds    chan func()
	results chan *job

	symbols   map[string]*symbol
	inflight  int
	nextStart time.Time
	sum       summary
}

type slot struct {
	user string
	rule *rule.Rule
	seen []string
}

type symbol struct {
	name    string
	slots   map[string]*slot
	due     time.Time
	busy    bool
	retries int
}

type job struct {
	symbol string
	slots  []*slot
	items  []twelvedata.NewsItem
	snap   *daily.Snapshot
	err    error
}

type summary struct {
	since                         time.Time
	polls, fresh, alerts, failure int
}

func NewWorker(src Source, market Market, repo *Repository, log *slog.Logger, cfg Config) *Worker {
	if cfg.Rate <= 0 {
		cfg.Rate = 400
	}
	if cfg.MinInterval == 0 {
		cfg.MinInterval = 2 * time.Minute
	}
	if cfg.Parallel <= 0 {
		cfg.Parallel = 16
	}
	if cfg.Tick == 0 {
		cfg.Tick = 250 * time.Millisecond
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Worker{
		src: src, market: market, repo: repo, log: log, cfg: cfg, gap: time.Minute / time.Duration(cfg.Rate),
		cmds: make(chan func(), 1024), results: make(chan *job, cfg.Parallel),
		symbols: map[string]*symbol{},
	}
}

// Load registers the stored news rules with the items they have already evaluated; call it before Run.
func (w *Worker) Load(ctx context.Context, stored []rule.Stored) error {
	saved, err := w.repo.Load(ctx)
	if err != nil {
		return err
	}
	now := w.cfg.Now()
	for _, s := range stored {
		if s.Rule.Mode != rule.News {
			continue
		}
		for _, name := range s.Rule.Symbols {
			sym := w.symbol(name, now)
			sym.slots[s.Rule.ID] = &slot{user: s.User, rule: s.Rule, seen: saved[slotKey{s.Rule.ID, name}]}
		}
	}
	return nil
}

func (w *Worker) symbol(name string, now time.Time) *symbol {
	sym, ok := w.symbols[name]
	if !ok {
		sym = &symbol{name: name, slots: map[string]*slot{}, due: now}
		w.symbols[name] = sym
	}
	return sym
}

// Add starts evaluating a news rule; a symbol not polled yet is polled as soon as the rate allows.
func (w *Worker) Add(user string, r *rule.Rule) {
	w.cmds <- func() {
		now := w.cfg.Now()
		for _, name := range r.Symbols {
			w.symbol(name, now).slots[r.ID] = &slot{user: user, rule: r}
		}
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
			w.log.Error("news: delete rule state", "rule", r.ID, "err", err)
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
		case j := <-w.results:
			w.inflight--
			w.apply(ctx, j)
		case <-tick.C:
			w.report()
		}
		w.dispatch(ctx)
	}
}

// interval is how often each symbol is polled: MinInterval, or longer when Rate cannot cover every symbol in it.
func (w *Worker) interval() time.Duration {
	return max(w.cfg.MinInterval, time.Duration(len(w.symbols))*w.gap)
}

// dispatch starts the most overdue polls, at most one per gap; idle time banks at most one second of polls.
func (w *Worker) dispatch(ctx context.Context) {
	now := w.cfg.Now()
	if w.inflight >= w.cfg.Parallel || now.Before(w.nextStart) {
		return
	}
	var ready []*symbol
	for _, sym := range w.symbols {
		if !sym.busy && !sym.due.After(now) {
			ready = append(ready, sym)
		}
	}
	sort.Slice(ready, func(i, j int) bool { return ready[i].due.Before(ready[j].due) })
	w.nextStart = maxTime(w.nextStart, now.Add(-time.Second))
	for _, sym := range ready {
		if w.inflight >= w.cfg.Parallel || now.Before(w.nextStart) {
			break
		}
		w.nextStart = w.nextStart.Add(w.gap)
		w.start(ctx, sym)
	}
}

func (w *Worker) start(ctx context.Context, sym *symbol) {
	sym.busy = true
	w.inflight++
	j := &job{symbol: sym.name, slots: make([]*slot, 0, len(sym.slots))}
	for _, sl := range sym.slots {
		j.slots = append(j.slots, sl)
	}
	ctx = twelvedata.WithPriority(ctx, twelvedata.Background)
	go func() {
		j.err = w.poll(ctx, j)
		if j.err == nil {
			j.snap, j.err = w.marketData(ctx, j)
		}
		select {
		case w.results <- j:
		case <-ctx.Done():
		}
	}()
}

// maxPages bounds the pages read in one poll. A further page is read only while the oldest item of the
// last one is still fresh for some rule, i.e. after downtime or a burst of news.
const maxPages = 3

// poll reads the symbol's latest news. The slots' seen ids are read-only while their symbol is busy.
func (w *Worker) poll(ctx context.Context, j *job) error {
	ids := map[string]bool{}
	for page := 1; page <= maxPages; page++ {
		items, err := w.src.PressReleases(ctx, j.symbol, page)
		if err != nil {
			return err
		}
		for _, it := range items {
			if !ids[it.ID] {
				ids[it.ID] = true
				j.items = append(j.items, it)
			}
		}
		if len(items) < twelvedata.NewsPageSize || !j.freshForAny(items[len(items)-1:]) {
			return nil
		}
	}
	return nil
}

func (j *job) freshForAny(items []twelvedata.NewsItem) bool {
	for _, sl := range j.slots {
		if len(Fresh(items, sl.rule.CreatedAt, sl.seen)) > 0 {
			return true
		}
	}
	return false
}

// marketData fetches the latest daily candle and fundamentals once per poll, and only when a rule
// that compares them has fresh items.
func (w *Worker) marketData(ctx context.Context, j *job) (*daily.Snapshot, error) {
	var pending []daily.Pending
	for _, sl := range j.slots {
		if sl.rule.DailyData && len(Fresh(j.items, sl.rule.CreatedAt, sl.seen)) > 0 {
			pending = append(pending, daily.Pending{Rule: sl.rule})
		}
	}
	if len(pending) == 0 {
		return nil, nil
	}
	snap, err := w.market.Snapshot(ctx, j.symbol, pending)
	var apiErr *twelvedata.APIError
	if errors.As(err, &apiErr) && apiErr.NotFound() {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &snap, nil
}

// apply evaluates the rules of a polled symbol on its fresh items and commits alerts with the seen ids.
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
	w.sum.polls++
	if j.err != nil {
		w.fail(sym, now, j.err)
		return
	}
	detected := now.UTC()
	var outs []Outcome
	var slots []*slot
	for _, sl := range j.slots {
		if sym.slots[sl.rule.ID] != sl {
			continue
		}
		fresh := Fresh(j.items, sl.rule.CreatedAt, sl.seen)
		if len(fresh) == 0 {
			continue
		}
		w.sum.fresh += len(fresh)
		var snap *daily.Snapshot
		if sl.rule.DailyData {
			snap = j.snap
		}
		outs = append(outs, Outcome{
			RuleID: sl.rule.ID, Symbol: sym.name, Seen: Remember(sl.seen, fresh),
			Alerts: Evaluate(sl.user, sl.rule, sym.name, fresh, snap, detected),
		})
		slots = append(slots, sl)
	}
	if len(outs) > 0 {
		if err := w.repo.Save(ctx, outs); err != nil {
			w.fail(sym, now, err)
			return
		}
		for i, sl := range slots {
			sl.seen = outs[i].Seen
			w.sum.alerts += len(outs[i].Alerts)
		}
	}
	sym.retries = 0
	sym.due = now.Add(w.interval())
}

func (w *Worker) fail(sym *symbol, now time.Time, err error) {
	w.sum.failure++
	var apiErr *twelvedata.APIError
	if errors.As(err, &apiErr) && apiErr.NotFound() {
		w.log.Warn("news: symbol unknown to the news API, next try in an hour", "symbol", sym.name, "err", err)
		sym.due = now.Add(time.Hour)
		return
	}
	if !errors.Is(err, context.Canceled) {
		w.log.Warn("news: poll failed", "symbol", sym.name, "retry", sym.retries, "err", err)
	}
	sym.due = now.Add(max(w.interval(), min(time.Minute<<min(sym.retries, 5), 30*time.Minute)))
	sym.retries++
}

// report logs one line per minute in which news arrived or polls failed.
func (w *Worker) report() {
	now := w.cfg.Now()
	if now.Sub(w.sum.since) < time.Minute {
		return
	}
	if w.sum.fresh > 0 || w.sum.failure > 0 {
		w.log.Info("news poll", "symbols", len(w.symbols), "interval", w.interval(), "polls", w.sum.polls,
			"fresh_items", w.sum.fresh, "alerts", w.sum.alerts, "failures", w.sum.failure)
	}
	w.sum = summary{since: now}
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
