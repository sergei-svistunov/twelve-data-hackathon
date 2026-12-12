package engine

import (
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	MaxSymbols = 1 << 20
	batchCap   = 256
)

type Batch struct {
	ticks []Tick
}

type Engine struct {
	shards []*shard
	mask   uint32
	sink   Sink
	pool   sync.Pool
	prices []atomic.Uint64
	done   chan struct{}
	wg     sync.WaitGroup
}

type shard struct {
	e     *Engine
	in    chan *Batch
	cmd   chan func(*shard)
	syms  []*symState
	alert Alert
	ticks atomic.Uint64
	fired atomic.Uint64
	rules atomic.Int64
	_     [64]byte
}

type symState struct {
	last float64
	has  bool
	// above is sorted by Level descending, below ascending: the rules closest
	// to the current price sit at the tail, so firing is a tail truncation.
	above []Rule
	below []Rule
}

// New creates an engine with nShards rounded up to a power of two.
func New(nShards int, sink Sink) *Engine {
	n := 1
	for n < nShards {
		n <<= 1
	}
	e := &Engine{
		shards: make([]*shard, n),
		mask:   uint32(n - 1),
		sink:   sink,
		prices: make([]atomic.Uint64, MaxSymbols),
		done:   make(chan struct{}),
	}
	e.pool.New = func() any { return &Batch{ticks: make([]Tick, 0, batchCap)} }
	for i := range e.shards {
		e.shards[i] = &shard{
			e:   e,
			in:  make(chan *Batch, 4096),
			cmd: make(chan func(*shard), 1024),
		}
	}
	return e
}

func (e *Engine) Start() {
	for _, s := range e.shards {
		e.wg.Add(1)
		go s.run()
	}
}

func (e *Engine) Stop() {
	close(e.done)
	e.wg.Wait()
}

func (e *Engine) shardOf(sym uint32) *shard {
	// Fibonacci hashing spreads sequential IDs across shards.
	return e.shards[(sym*2654435769)>>16&e.mask]
}

func (e *Engine) LastPrice(sym uint32) (float64, bool) {
	if sym >= MaxSymbols {
		return 0, false
	}
	b := e.prices[sym].Load()
	if b == 0 {
		return 0, false
	}
	return math.Float64frombits(b), true
}

// AddRule registers r. If the last known price already satisfies it, it fires immediately.
func (e *Engine) AddRule(r Rule) {
	e.shardOf(r.Sym).cmd <- func(s *shard) { s.addRule(r) }
}

// RemoveRule reports whether the rule was still active (not fired) and was removed.
func (e *Engine) RemoveRule(sym uint32, id uint64) bool {
	res := make(chan bool, 1)
	e.shardOf(sym).cmd <- func(s *shard) { res <- s.removeRule(sym, id) }
	return <-res
}

// Sync blocks until every shard has applied all previously queued commands.
func (e *Engine) Sync() {
	var wg sync.WaitGroup
	for _, s := range e.shards {
		wg.Add(1)
		s.cmd <- func(*shard) { wg.Done() }
	}
	wg.Wait()
}

type Stats struct {
	Ticks       uint64
	Fired       uint64
	ActiveRules int64
	QueueDepth  int
}

func (e *Engine) Stats() Stats {
	var st Stats
	for _, s := range e.shards {
		st.Ticks += s.ticks.Load()
		st.Fired += s.fired.Load()
		st.ActiveRules += s.rules.Load()
		st.QueueDepth += len(s.in)
	}
	return st
}

func (s *shard) run() {
	defer s.e.wg.Done()
	for {
		select {
		case b := <-s.in:
			s.process(b)
		case c := <-s.cmd:
			c(s)
		case <-s.e.done:
			return
		}
	}
}

func (s *shard) process(b *Batch) {
	for i := range b.ticks {
		s.onTick(&b.ticks[i])
	}
	s.ticks.Add(uint64(len(b.ticks)))
	b.ticks = b.ticks[:0]
	s.e.pool.Put(b)
}

func (s *shard) state(sym uint32) *symState {
	if int(sym) >= len(s.syms) {
		n := max(int(sym)+1, 2*len(s.syms), 64)
		grown := make([]*symState, n)
		copy(grown, s.syms)
		s.syms = grown
	}
	st := s.syms[sym]
	if st == nil {
		st = &symState{}
		s.syms[sym] = st
	}
	return st
}

func (s *shard) onTick(t *Tick) {
	st := s.state(t.Sym)
	p := t.Price
	st.last, st.has = p, true
	if t.Sym < MaxSymbols {
		s.e.prices[t.Sym].Store(math.Float64bits(p))
	}
	if n := len(st.above); n > 0 && st.above[n-1].Level <= p {
		for n > 0 && st.above[n-1].Level <= p {
			n--
			s.fire(&st.above[n], t)
		}
		st.above = st.above[:n]
	}
	if n := len(st.below); n > 0 && st.below[n-1].Level >= p {
		for n > 0 && st.below[n-1].Level >= p {
			n--
			s.fire(&st.below[n], t)
		}
		st.below = st.below[:n]
	}
}

func (s *shard) fire(r *Rule, t *Tick) {
	a := &s.alert
	a.Rule = *r
	a.Price = t.Price
	a.TS = t.TS
	a.Recv = t.Recv
	a.Fired = time.Now().UnixNano()
	s.fired.Add(1)
	s.rules.Add(-1)
	s.e.sink(a)
}

func (s *shard) addRule(r Rule) {
	st := s.state(r.Sym)
	s.rules.Add(1)
	if st.has && satisfied(r.Kind, r.Level, st.last) {
		now := time.Now().UnixNano()
		s.fire(&r, &Tick{Sym: r.Sym, Price: st.last, Recv: now})
		return
	}
	switch r.Kind {
	case Above:
		i := sort.Search(len(st.above), func(i int) bool { return st.above[i].Level < r.Level })
		st.above = insertAt(st.above, i, r)
	case Below:
		i := sort.Search(len(st.below), func(i int) bool { return st.below[i].Level > r.Level })
		st.below = insertAt(st.below, i, r)
	}
}

func (s *shard) removeRule(sym uint32, id uint64) bool {
	if int(sym) >= len(s.syms) || s.syms[sym] == nil {
		return false
	}
	st := s.syms[sym]
	if removeByID(&st.above, id) || removeByID(&st.below, id) {
		s.rules.Add(-1)
		return true
	}
	return false
}

func satisfied(k Kind, level, p float64) bool {
	switch k {
	case Above:
		return p >= level
	case Below:
		return p <= level
	}
	return false
}

func insertAt(rs []Rule, i int, r Rule) []Rule {
	rs = append(rs, Rule{})
	copy(rs[i+1:], rs[i:])
	rs[i] = r
	return rs
}

func removeByID(rs *[]Rule, id uint64) bool {
	s := *rs
	for i := range s {
		if s[i].ID == id {
			*rs = append(s[:i], s[i+1:]...)
			return true
		}
	}
	return false
}

// Ingester batches ticks per shard. Not safe for concurrent use: one per feed goroutine.
type Ingester struct {
	e       *Engine
	pending []*Batch
	marked  []bool
	dirty   []int
}

func (e *Engine) NewIngester() *Ingester {
	n := len(e.shards)
	return &Ingester{e: e, pending: make([]*Batch, n), marked: make([]bool, n), dirty: make([]int, 0, n)}
}

func (in *Ingester) Push(t Tick) {
	i := int((t.Sym * 2654435769) >> 16 & in.e.mask)
	b := in.pending[i]
	if b == nil {
		b = in.e.pool.Get().(*Batch)
		in.pending[i] = b
		if !in.marked[i] {
			in.marked[i] = true
			in.dirty = append(in.dirty, i)
		}
	}
	b.ticks = append(b.ticks, t)
	if len(b.ticks) >= batchCap {
		in.send(i)
	}
}

func (in *Ingester) send(i int) {
	b := in.pending[i]
	in.pending[i] = nil
	in.e.shards[i].in <- b
}

// Flush sends all partial batches. Call it whenever the feed reader is about to block.
func (in *Ingester) Flush() {
	for _, i := range in.dirty {
		in.marked[i] = false
		if in.pending[i] != nil {
			in.send(i)
		}
	}
	in.dirty = in.dirty[:0]
}
