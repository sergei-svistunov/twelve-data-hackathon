// Package engine evaluates stream rules on ticks. Symbols are sharded across
// goroutines; each shard exclusively owns the state of its symbols, so the
// tick path takes no locks. Alerts and the edge state that produced them are
// committed in one transaction before a synchronous ingest returns.
package engine

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"events/app/alert"
	"events/app/market"
	"events/app/rule"
	"events/app/store"
)

type Tick struct {
	Symbol string
	Price  float64
	// TS is the market time of the tick; candles are bucketed by it.
	TS time.Time
	// Recv, when set, is when a feed event arrived: the alert's triggered_at,
	// and the start of the monotonic latency measurement.
	Recv time.Time
}

type Engine struct {
	store  store.Store
	batch  store.Batch
	log    *slog.Logger
	shards []*shard
	wg     sync.WaitGroup
	// OnAlerts is called after alerts are durable, from shard goroutines.
	OnAlerts func([]alert.Alert)
	// Candles, when set before rules are added, warms indicators of real
	// symbols up with recent closed candles.
	Candles market.CandleSource

	commits chan *commitReq
	// direct: the store groups concurrent commits itself, so each shard
	// commits (and encodes) its own batch and the committer is not used.
	direct bool
	cwg     sync.WaitGroup
	warm    *warmer

	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	closed bool
	work   sync.WaitGroup

	// sendMu guards the shard inputs: senders hold it for reading, and Stop
	// takes it for writing before closing them, so nothing sends on a closed channel.
	sendMu  sync.RWMutex
	stopped bool

	stats counters
	// evalSyms counts EVAL: symbols whose state a tick created before any rule.
	evalSyms atomic.Int64
}

// MaxEvalSymbols bounds the EVAL: symbols that keep candles before any rule
// uses them: /eval/ticks is public. app/eval rejects new symbols past the same
// bound, so the engine never drops ticks it was given.
const MaxEvalSymbols = 10_000

func New(st store.Store, log *slog.Logger, shards int) *Engine {
	e := &Engine{store: st, log: log, commits: make(chan *commitReq, shards)}
	_, e.direct = st.(store.Grouping)
	e.ctx, e.cancel = context.WithCancel(context.Background())
	e.warm = newWarmer(e)
	for i := 0; i < shards; i++ {
		e.shards = append(e.shards, newShard(e))
	}
	return e
}

func (e *Engine) Start() {
	e.cwg.Add(1)
	go func() {
		defer e.cwg.Done()
		e.committer()
	}()
	for _, s := range e.shards {
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			s.run()
		}()
	}
	e.warm.start()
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

// ErrStopped is returned for ticks that arrive after Stop.
var ErrStopped = errors.New("engine stopped")

// open takes the read side of sendMu unless the engine is stopped; the caller
// must call e.sendMu.RUnlock when it returns true.
func (e *Engine) open() bool {
	e.sendMu.RLock()
	if e.stopped {
		e.sendMu.RUnlock()
		return false
	}
	return true
}

func (e *Engine) Stop() {
	e.sendMu.Lock()
	e.stopped = true
	e.sendMu.Unlock()
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	e.cancel()
	e.work.Wait()
	for _, s := range e.shards {
		close(s.in)
	}
	e.wg.Wait()
	close(e.commits)
	e.cwg.Wait()
}

func (e *Engine) shardIdx(symbol string) int {
	h := uint32(2166136261)
	for i := 0; i < len(symbol); i++ {
		h ^= uint32(symbol[i])
		h *= 16777619
	}
	return int(h % uint32(len(e.shards)))
}

func (e *Engine) shardOf(symbol string) *shard { return e.shards[e.shardIdx(symbol)] }

// Load restores stream rules with their edge state; call before Start-ing feeds.
func (e *Engine) Load(all []rule.Stored, states []store.RuleState) {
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
}

// AddRule registers a stream rule; restored carries persisted state per symbol.
func (e *Engine) AddRule(user string, r *rule.Rule, restored map[string]rule.State) {
	if !e.open() {
		return
	}
	defer e.sendMu.RUnlock()
	for _, sym := range r.Symbols {
		st, ok := restored[sym]
		if !ok {
			st = r.NewState()
		}
		k := rule.SymbolKey(sym)
		e.shardOf(k).in <- &addSlot{user: user, rule: r, symbol: k, name: sym, state: st}
	}
}

func (e *Engine) RemoveRule(id string, symbols []string) {
	if !e.open() {
		return
	}
	defer e.sendMu.RUnlock()
	for _, sym := range symbols {
		k := rule.SymbolKey(sym)
		e.shardOf(k).in <- &removeSlot{ruleID: id, symbol: k}
	}
}

// Sync waits until every shard has processed, and committed, everything sent before the call.
func (e *Engine) Sync() {
	if !e.open() {
		return
	}
	defer e.sendMu.RUnlock()
	done := make(chan struct{}, len(e.shards))
	for _, s := range e.shards {
		s.in <- barrier{done: done}
	}
	for range e.shards {
		<-done
	}
}

var batchPool = sync.Pool{New: func() any { return &tickBatch{ticks: make([]Tick, 0, 8)} }}

func getBatch() *tickBatch { return batchPool.Get().(*tickBatch) }

func putBatch(b *tickBatch) {
	if cap(b.ticks) > 4096 {
		return
	}
	clear(b.ticks)
	b.ticks, b.done = b.ticks[:0], nil
	batchPool.Put(b)
}

var groupPool = sync.Pool{New: func() any { return new([]*tickBatch) }}

// Ingest feeds ticks into the engine; the slice can be reused once it
// returns. With wait=true it returns only after every tick has been checked
// and its alerts are committed.
func (e *Engine) Ingest(ticks []Tick, wait bool) error {
	if !wait {
		if !e.open() {
			return ErrStopped
		}
		defer e.sendMu.RUnlock()
		e.dispatch(ticks, false)
		return nil
	}
	done, err := e.Enqueue(ticks)
	if err != nil {
		return err
	}
	return done()
}

// Enqueue queues ticks behind everything sent before and returns a function
// that waits until they are checked and their alerts committed. Ticks of one
// symbol are handled in the order of Enqueue calls, so a caller may serialize
// only the enqueue and wait outside its lock.
func (e *Engine) Enqueue(ticks []Tick) (wait func() error, err error) {
	if !e.open() {
		return nil, ErrStopped
	}
	results := e.dispatch(ticks, true)
	e.sendMu.RUnlock()
	return func() error {
		var first error
		for _, c := range results {
			if err := <-c; err != nil && first == nil {
				first = err
			}
		}
		return first
	}, nil
}

// dispatch sends ticks to their shards; with wait it returns one result channel per shard used.
func (e *Engine) dispatch(ticks []Tick, wait bool) []chan error {
	if len(ticks) == 0 {
		return nil
	}
	if len(ticks) == 1 {
		b := getBatch()
		b.ticks = append(b.ticks, ticks[0])
		var results []chan error
		if wait {
			b.done = make(chan error, 1)
			results = []chan error{b.done}
		}
		e.shards[e.shardIdx(ticks[0].Symbol)].in <- b
		return results
	}
	gp := groupPool.Get().(*[]*tickBatch)
	groups := *gp
	if len(groups) < len(e.shards) {
		groups = make([]*tickBatch, len(e.shards))
	}
	for i := range ticks {
		k := e.shardIdx(ticks[i].Symbol)
		if groups[k] == nil {
			groups[k] = getBatch()
		}
		groups[k].ticks = append(groups[k].ticks, ticks[i])
	}
	var results []chan error
	for k, b := range groups {
		if b == nil {
			continue
		}
		groups[k] = nil
		if wait {
			b.done = make(chan error, 1)
			results = append(results, b.done)
		}
		e.shards[k].in <- b
	}
	*gp = groups
	groupPool.Put(gp)
	return results
}

type msg interface{}

type tickBatch struct {
	ticks []Tick
	done  chan error
}

type addSlot struct {
	user   string
	rule   *rule.Rule
	symbol string // rule.SymbolKey of name
	name   string
	state  rule.State
}

type removeSlot struct{ ruleID, symbol string }

type barrier struct{ done chan struct{} }

type slot struct {
	user string
	rule *rule.Rule
	// symbol is the rule's spelling, used in alerts and rule_state; the
	// shard indexes it by rule.SymbolKey.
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
	// lastTS is the latest EVAL: tick, stored with the alerts it produced so
	// /eval/ticks can reject out-of-order ticks after a restart.
	lastTS  int64
	tsDirty bool
	// feedMin is the latest minute the feed has stamped an event with.
	feedMin int64
}

func (s *symState) Price() (float64, bool) { return s.price, s.hasPrice }

// Warming: a real symbol's missing indicator still has a /time_series warm-up
// coming; an EVAL: symbol's has none, so its comparisons are plainly false.
func (s *symState) Warming() bool { return !persisted(s.symbol) }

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
	e         *Engine
	in        chan msg
	syms      map[string]*symState
	dirty     []*slot
	dirtyIvs  []*ivState
	dirtySyms []*symState
	// alerts and waiters wait for the next commit, which happens once the
	// input queue is drained, so a burst of messages shares one transaction.
	alerts  []alert.Alert
	recv    []time.Time
	waiters []chan error
	prev    []uint8
	req     commitReq
	batch   store.Batch // used when the engine commits directly
}

func newShard(e *Engine) *shard {
	s := &shard{e: e, in: make(chan msg, 1024), syms: make(map[string]*symState)}
	s.req.done = make(chan error, 1)
	return s
}

const (
	flushEvery = time.Second
	// maxDrain bounds how many queued messages share one commit, so alerts of
	// early messages are not held back by a long queue.
	maxDrain = 1024
)

func (s *shard) run() {
	tick := time.NewTicker(flushEvery)
	defer tick.Stop()
	for {
		select {
		case m, ok := <-s.in:
			if !ok {
				s.commit()
				return
			}
			s.handle(m)
			open := s.drain()
			// Rule state is committed with the batch that changed it, alert or
			// not: a Fired reset lost in a crash would swallow the next firing.
			if len(s.alerts) > 0 || len(s.waiters) > 0 || len(s.dirty) > 0 {
				s.commit()
			}
			if !open {
				s.commit()
				return
			}
		case <-tick.C:
			if len(s.dirty) > 0 || len(s.dirtyIvs) > 0 {
				s.commit()
			}
		}
	}
}

// drain handles the messages already queued; it reports false once the input is closed.
func (s *shard) drain() bool {
	for range maxDrain {
		select {
		case m, ok := <-s.in:
			if !ok {
				return false
			}
			s.handle(m)
		default:
			return true
		}
	}
	return true
}

func (s *shard) handle(m msg) {
	switch v := m.(type) {
	case *tickBatch:
		s.ticks(v.ticks)
		if v.done != nil {
			s.waiters = append(s.waiters, v.done)
		}
		putBatch(v)
	case *addSlot:
		sym := s.symbol(v.symbol)
		sym.slots = append(sym.slots, &slot{user: v.user, rule: v.rule, symbol: v.name, st: v.state})
		s.e.warm.rules(v.symbol, 1)
		for _, ind := range v.rule.Indicators {
			s.attach(sym, ind)
		}
	case *removeSlot:
		s.remove(v)
	case warmup:
		s.onWarmup(v)
	case barrier:
		s.commit()
		v.done <- struct{}{}
	}
}

func (s *shard) remove(v *removeSlot) {
	sym := s.syms[v.symbol]
	if sym == nil {
		return
	}
	for i, sl := range sym.slots {
		if sl.rule.ID != v.ruleID {
			continue
		}
		sl.gone = true
		sym.slots = slices.Delete(sym.slots, i, i+1)
		s.e.warm.rules(v.symbol, -1)
		for _, ind := range sl.rule.Indicators {
			s.detach(sym, ind)
		}
		break
	}
	if len(sym.slots) == 0 && len(sym.ivs) == 0 {
		delete(s.syms, v.symbol)
	}
}

// symbol returns the state of a symbol, creating it. An EVAL: symbol builds
// candles at every intraday interval from its first tick, rules or not: it has
// no other history, so an indicator rule added later still sees every candle.
func (s *shard) symbol(name string) *symState {
	if sym := s.syms[name]; sym != nil {
		return sym
	}
	sym := &symState{symbol: name}
	s.syms[name] = sym
	if persisted(name) {
		for _, in := range intradayIntervals {
			iv := newIvState(name, in.name, in.secs)
			if err := iv.load(context.Background(), s.e.store); err != nil {
				s.e.log.Error("load candles", "symbol", name, "interval", in.name, "err", err)
			}
			sym.ivs = append(sym.ivs, iv)
		}
	}
	return sym
}

// ticks evaluates the rules of each tick's symbol. A real symbol without rules
// has no state: a rule added later only reads ticks that arrive after it.
func (s *shard) ticks(ticks []Tick) {
	s.e.stats.ticks.Add(int64(len(ticks)))
	for i := range ticks {
		t := &ticks[i]
		sym := s.syms[t.Symbol]
		if sym == nil {
			if !persisted(t.Symbol) || s.e.evalSyms.Load() >= MaxEvalSymbols {
				continue
			}
			s.e.evalSyms.Add(1)
			sym = s.symbol(t.Symbol)
		}
		// A feed event stamped with an older minute than one already seen
		// is a correction to a closed candle's close, not a new price
		// (organizers, 2026-12-12): it moves the indicators, not the rules.
		if !t.Recv.IsZero() {
			m := market.Bucket(t.TS.Unix(), 60)
			if m < sym.feedMin {
				s.correct(sym, t)
				continue
			}
			sym.feedMin = m
		}
		if persisted(sym.symbol) {
			sym.lastTS = t.TS.UnixNano()
			if !sym.tsDirty {
				sym.tsDirty = true
				s.dirtySyms = append(s.dirtySyms, sym)
			}
		}
		s.advance(sym, t)
		sym.price, sym.hasPrice = t.Price, true
		for _, sl := range sym.slots {
			fired := sl.st.Fired
			if len(sl.st.Prev) > 0 {
				s.prev = append(s.prev[:0], sl.st.Prev...)
			}
			if sl.rule.Step(sym, &sl.st) {
				s.alerts = append(s.alerts, s.alertFor(sl, t))
				recv := t.Recv
				if recv.IsZero() {
					recv = time.Now()
				}
				s.recv = append(s.recv, recv)
			}
			if fired != sl.st.Fired || len(sl.st.Prev) > 0 && !bytes.Equal(s.prev, sl.st.Prev) {
				s.markDirty(sl)
			}
		}
	}
}

// advance feeds the tick to the candle builders. A tick that opens a new
// interval closes the previous candle and moves the indicators before any rule
// sees the tick, so rules always read values of closed candles only.
func (s *shard) advance(sym *symState, t *Tick) {
	ts := t.TS.Unix()
	for _, iv := range sym.ivs {
		if closed, ok := iv.builder.Update(ts, t.Price); ok {
			iv.closedLast = iv.lastTick
			iv.onClose(closed)
		}
		iv.lastTick = ts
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

// alertFor builds the alert of a firing slot. For feed ticks triggered_at is
// the moment the event arrived: the WebSocket timestamp is the minute the price
// belongs to, not the moment of the price (organizers, 2026-12-12), and latency
// is measured from arrival. detected_at is that moment plus the monotonic time
// since, so a step of the wall clock cannot show up as latency. EVAL: ticks
// keep their own timestamp.
func (s *shard) alertFor(sl *slot, t *Tick) alert.Alert {
	at, det := t.TS.UTC(), time.Now()
	if !t.Recv.IsZero() {
		at = t.Recv.UTC().Truncate(time.Millisecond)
		if el := det.Sub(t.Recv); el >= 0 {
			det = at.Add(el)
		}
	}
	return alert.Alert{
		ID: alert.NewID(), UserID: sl.user, RuleID: sl.rule.ID, Symbol: sl.symbol,
		TriggeredAt: at, DetectedAt: det.UTC(), Values: map[string]any{"price": t.Price},
	}
}

// commit makes pending alerts durable together with every dirty rule state
// and candle in one transaction, then notifies. On failure everything stays
// pending and is retried with the next commit.
func (s *shard) commit() {
	if len(s.alerts) == 0 && len(s.dirty) == 0 && len(s.dirtyIvs) == 0 && len(s.dirtySyms) == 0 {
		s.release(nil)
		return
	}
	s.req.alerts, s.req.slots, s.req.ivs, s.req.syms = s.alerts, s.dirty, s.dirtyIvs, s.dirtySyms
	var err error
	if s.e.direct {
		t0 := time.Now()
		s.req.fill(&s.batch)
		err = s.e.commitBatch(&s.batch, t0)
	} else {
		s.e.commits <- &s.req
		err = <-s.req.done
	}
	if err != nil {
		s.e.log.Error("commit alerts and rule state", "err", err)
		s.release(err)
		return
	}
	for _, sl := range s.dirty {
		sl.dirty = false
	}
	clear(s.dirty)
	s.dirty = s.dirty[:0]
	for _, iv := range s.dirtyIvs {
		iv.written()
	}
	clear(s.dirtyIvs)
	s.dirtyIvs = s.dirtyIvs[:0]
	for _, sym := range s.dirtySyms {
		sym.tsDirty = false
	}
	clear(s.dirtySyms)
	s.dirtySyms = s.dirtySyms[:0]
	now := time.Now()
	for _, r := range s.recv {
		s.e.stats.latency.Record(now.Sub(r).Nanoseconds())
	}
	s.recv = s.recv[:0]
	if len(s.alerts) > 0 && s.e.OnAlerts != nil {
		s.e.OnAlerts(s.alerts)
	}
	clear(s.alerts)
	s.alerts = s.alerts[:0]
	s.release(nil)
}

func (s *shard) release(err error) {
	for _, w := range s.waiters {
		w <- err
	}
	clear(s.waiters)
	s.waiters = s.waiters[:0]
}
