// Package engine evaluates stream rules on ticks. Symbols are sharded across
// goroutines; each shard exclusively owns the state of its symbols, so the
// tick path takes no locks. Alerts and the edge state that produced them are
// committed in one transaction before a synchronous ingest returns.
package engine

import (
	"context"
	"database/sql"
	"hash/fnv"
	"log/slog"
	"sync"
	"time"

	"events/app/alert"
	"events/app/market"
	"events/app/platform/sqlite"
	"events/app/rule"
)

type Tick struct {
	Symbol string
	Price  float64
	TS     time.Time
}

type Engine struct {
	db     *sqlite.DB
	log    *slog.Logger
	shards []*shard
	wg     sync.WaitGroup
	// OnAlerts is called after alerts are durable, from shard goroutines.
	OnAlerts func([]alert.Alert)
	// Candles, when set before rules are added, warms indicators of real
	// symbols up with recent closed candles.
	Candles market.CandleSource

	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	closed bool
	work   sync.WaitGroup
}

func New(db *sqlite.DB, log *slog.Logger, shards int) *Engine {
	e := &Engine{db: db, log: log}
	e.ctx, e.cancel = context.WithCancel(context.Background())
	for i := 0; i < shards; i++ {
		e.shards = append(e.shards, newShard(e))
	}
	return e
}

func (e *Engine) Start() {
	for _, s := range e.shards {
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			s.run()
		}()
	}
}

// beginWork registers a background goroutine unless the engine is stopping.
func (e *Engine) beginWork() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return false
	}
	e.work.Add(1)
	return true
}

func (e *Engine) Stop() {
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	e.cancel()
	e.work.Wait()
	for _, s := range e.shards {
		close(s.in)
	}
	e.wg.Wait()
}

func (e *Engine) shardOf(symbol string) *shard {
	h := fnv.New32a()
	h.Write([]byte(symbol))
	return e.shards[int(h.Sum32())%len(e.shards)]
}

// Load restores rules and their edge state; call before Start-ing feeds.
func (e *Engine) Load(ctx context.Context, rules *rule.Repository) error {
	all, err := rules.All(ctx)
	if err != nil {
		return err
	}
	states, err := rules.LoadStates(ctx)
	if err != nil {
		return err
	}
	byKey := make(map[[2]string]rule.State, len(states))
	for _, s := range states {
		byKey[[2]string{s.RuleID, s.Symbol}] = s.State
	}
	for _, s := range all {
		if s.Rule.Mode != rule.Stream {
			continue
		}
		restored := make(map[string]rule.State, len(s.Rule.Symbols))
		for _, sym := range s.Rule.Symbols {
			if st, ok := byKey[[2]string{s.Rule.ID, sym}]; ok && len(st.Prev) == s.Rule.Slots() {
				restored[sym] = st
			}
		}
		e.AddRule(s.User, s.Rule, restored)
	}
	e.Sync()
	return nil
}

// AddRule registers a stream rule; restored carries persisted state per symbol.
func (e *Engine) AddRule(user string, r *rule.Rule, restored map[string]rule.State) {
	for _, sym := range r.Symbols {
		st, ok := restored[sym]
		if !ok {
			st = r.NewState()
		}
		e.shardOf(sym).in <- addSlot{user: user, rule: r, symbol: sym, state: st}
	}
}

func (e *Engine) RemoveRule(id string, symbols []string) {
	for _, sym := range symbols {
		e.shardOf(sym).in <- removeSlot{ruleID: id, symbol: sym}
	}
}

// Sync waits until every shard has processed everything sent before the call.
func (e *Engine) Sync() {
	done := make(chan struct{}, len(e.shards))
	for _, s := range e.shards {
		s.in <- barrier{done: done}
	}
	for range e.shards {
		<-done
	}
}

// Ingest feeds ticks into the engine. With wait=true it returns only after
// every tick has been checked and its alerts are committed.
func (e *Engine) Ingest(ticks []Tick, wait bool) error {
	if len(ticks) == 0 {
		return nil
	}
	if len(e.shards) == 1 {
		return e.send(e.shards[0], ticks, wait)
	}
	groups := make([][]Tick, len(e.shards))
	idx := make(map[*shard]int, len(e.shards))
	for i, s := range e.shards {
		idx[s] = i
	}
	for _, t := range ticks {
		i := idx[e.shardOf(t.Symbol)]
		groups[i] = append(groups[i], t)
	}
	var first error
	var results []chan error
	for i, g := range groups {
		if len(g) == 0 {
			continue
		}
		var done chan error
		if wait {
			done = make(chan error, 1)
			results = append(results, done)
		}
		e.shards[i].in <- tickBatch{ticks: g, done: done}
	}
	for _, c := range results {
		if err := <-c; err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (e *Engine) send(s *shard, ticks []Tick, wait bool) error {
	var done chan error
	if wait {
		done = make(chan error, 1)
	}
	s.in <- tickBatch{ticks: ticks, done: done}
	if wait {
		return <-done
	}
	return nil
}

type msg interface{}

type tickBatch struct {
	ticks []Tick
	done  chan error
}

type addSlot struct {
	user   string
	rule   *rule.Rule
	symbol string
	state  rule.State
}

type removeSlot struct{ ruleID, symbol string }

type barrier struct{ done chan struct{} }

type slot struct {
	user   string
	rule   *rule.Rule
	symbol string
	st     rule.State
	dirty  bool
	gone   bool
}

type symState struct {
	symbol   string
	price    float64
	hasPrice bool
	slots    []*slot
	ivs      []*ivState
	byKey    map[string]*calcEntry
}

func (s *symState) Price() (float64, bool) { return s.price, s.hasPrice }

// Indicator is the value on the latest closed candle; it changes only when a candle closes.
func (s *symState) Indicator(ind *rule.Indicator) (float64, bool) {
	if e := s.byKey[ind.Key]; e != nil {
		return e.val, e.ok
	}
	return 0, false
}

func (s *symState) Field(string) (float64, bool) { return 0, false }

func (s *symState) iv(interval string) *ivState {
	for _, iv := range s.ivs {
		if iv.interval == interval {
			return iv
		}
	}
	return nil
}

type shard struct {
	e        *Engine
	in       chan msg
	syms     map[string]*symState
	dirty    []*slot
	dirtyIvs []*ivState
}

func newShard(e *Engine) *shard {
	return &shard{e: e, in: make(chan msg, 256), syms: make(map[string]*symState)}
}

const flushEvery = time.Second

func (s *shard) run() {
	tick := time.NewTicker(flushEvery)
	defer tick.Stop()
	ctx := context.Background()
	for {
		select {
		case m, ok := <-s.in:
			if !ok {
				s.flush(ctx, nil)
				return
			}
			s.handle(ctx, m)
		case <-tick.C:
			if len(s.dirty) > 0 || len(s.dirtyIvs) > 0 {
				if err := s.flush(ctx, nil); err != nil {
					s.e.log.Error("flush rule state", "err", err)
				}
			}
		}
	}
}

func (s *shard) handle(ctx context.Context, m msg) {
	switch v := m.(type) {
	case tickBatch:
		err := s.ticks(ctx, v.ticks, v.done != nil)
		if v.done != nil {
			v.done <- err
		}
	case addSlot:
		sym := s.syms[v.symbol]
		if sym == nil {
			sym = &symState{symbol: v.symbol}
			s.syms[v.symbol] = sym
		}
		sym.slots = append(sym.slots, &slot{user: v.user, rule: v.rule, symbol: v.symbol, st: v.state})
		for _, ind := range v.rule.Indicators {
			s.attach(sym, ind)
		}
	case removeSlot:
		if sym := s.syms[v.symbol]; sym != nil {
			for i, sl := range sym.slots {
				if sl.rule.ID == v.ruleID {
					sl.gone = true
					sym.slots = append(sym.slots[:i], sym.slots[i+1:]...)
					for _, ind := range sl.rule.Indicators {
						s.detach(sym, ind)
					}
					break
				}
			}
		}
	case warmup:
		s.onWarmup(v)
	case barrier:
		v.done <- struct{}{}
	}
}

func (s *shard) ticks(ctx context.Context, ticks []Tick, sync bool) error {
	var alerts []alert.Alert
	for i := range ticks {
		t := &ticks[i]
		sym := s.syms[t.Symbol]
		if sym == nil {
			sym = &symState{symbol: t.Symbol}
			s.syms[t.Symbol] = sym
		}
		s.advance(sym, t)
		sym.price, sym.hasPrice = t.Price, true
		for _, sl := range sym.slots {
			if sl.rule.Step(sym, &sl.st) {
				alerts = append(alerts, s.alertFor(sl, sym, t))
				s.markDirty(sl)
			} else if sl.rule.Slots() > 0 {
				s.markDirty(sl)
			}
		}
	}
	if len(alerts) == 0 && !sync {
		return nil
	}
	if err := s.flush(ctx, alerts); err != nil {
		s.e.log.Error("commit alerts", "err", err)
		return err
	}
	if len(alerts) > 0 && s.e.OnAlerts != nil {
		s.e.OnAlerts(alerts)
	}
	return nil
}

// advance feeds the tick to the candle builders. A tick that opens a new
// interval closes the previous candle and moves the indicators before any rule
// sees the tick, so rules always read values of closed candles only.
func (s *shard) advance(sym *symState, t *Tick) {
	ts := t.TS.Unix()
	for _, iv := range sym.ivs {
		if closed, ok := iv.builder.Update(ts, t.Price); ok {
			iv.onClose(closed)
		}
		if iv.persist && !iv.dirty {
			iv.dirty = true
			s.dirtyIvs = append(s.dirtyIvs, iv)
		}
	}
}

func (s *shard) markDirty(sl *slot) {
	if !sl.dirty {
		sl.dirty = true
		s.dirty = append(s.dirty, sl)
	}
}

func (s *shard) alertFor(sl *slot, sym *symState, t *Tick) alert.Alert {
	vals := map[string]any{"price": t.Price}
	return alert.Alert{
		ID: alert.NewID(), UserID: sl.user, RuleID: sl.rule.ID, Symbol: sl.symbol,
		TriggeredAt: t.TS.UTC(), DetectedAt: time.Now().UTC(), Values: vals,
	}
}

// flush commits alerts together with every dirty rule state in one transaction.
func (s *shard) flush(ctx context.Context, alerts []alert.Alert) error {
	if len(alerts) == 0 && len(s.dirty) == 0 && len(s.dirtyIvs) == 0 {
		return nil
	}
	err := s.e.db.Tx(ctx, func(tx *sql.Tx) error {
		for i := range alerts {
			if err := alert.Insert(ctx, tx, &alerts[i]); err != nil {
				return err
			}
		}
		for _, sl := range s.dirty {
			if sl.gone {
				continue
			}
			if err := rule.SaveState(ctx, tx, sl.rule.ID, sl.symbol, &sl.st); err != nil {
				return err
			}
		}
		for _, iv := range s.dirtyIvs {
			if err := iv.write(ctx, tx); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, sl := range s.dirty {
		sl.dirty = false
	}
	s.dirty = s.dirty[:0]
	for _, iv := range s.dirtyIvs {
		iv.written()
	}
	s.dirtyIvs = s.dirtyIvs[:0]
	return nil
}
