package engine

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type collector struct {
	mu     sync.Mutex
	alerts []Alert
}

func (c *collector) sink(a *Alert) {
	c.mu.Lock()
	c.alerts = append(c.alerts, *a)
	c.mu.Unlock()
}

func (c *collector) ids() map[uint64]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := map[uint64]int{}
	for _, a := range c.alerts {
		m[a.Rule.ID]++
	}
	return m
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timeout")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestThresholdFiresOnceAtCrossing(t *testing.T) {
	c := &collector{}
	e := New(4, c.sink)
	e.Start()
	defer e.Stop()

	e.AddRule(Rule{ID: 1, Sym: 7, Kind: Above, Level: 100})
	e.AddRule(Rule{ID: 2, Sym: 7, Kind: Above, Level: 105})
	e.AddRule(Rule{ID: 3, Sym: 7, Kind: Below, Level: 90})
	e.AddRule(Rule{ID: 4, Sym: 8, Kind: Above, Level: 1})
	e.Sync()

	in := e.NewIngester()
	for _, p := range []float64{95, 99.99, 100, 101, 99, 104, 106, 106, 89, 120, 80} {
		in.Push(Tick{Sym: 7, Price: p})
	}
	in.Flush()

	waitFor(t, func() bool { return e.Stats().Ticks == 11 })
	ids := c.ids()
	if len(ids) != 3 || ids[1] != 1 || ids[2] != 1 || ids[3] != 1 {
		t.Fatalf("got %v", ids)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	want := map[uint64]float64{1: 100, 2: 106, 3: 89}
	for _, a := range c.alerts {
		if a.Price != want[a.Rule.ID] {
			t.Errorf("rule %d fired at %v, want %v", a.Rule.ID, a.Price, want[a.Rule.ID])
		}
	}
}

func TestAddRuleFiresImmediatelyWhenAlreadySatisfied(t *testing.T) {
	c := &collector{}
	e := New(2, c.sink)
	e.Start()
	defer e.Stop()

	in := e.NewIngester()
	in.Push(Tick{Sym: 1, Price: 50})
	in.Flush()
	waitFor(t, func() bool { return e.Stats().Ticks == 1 })

	e.AddRule(Rule{ID: 9, Sym: 1, Kind: Below, Level: 60})
	e.AddRule(Rule{ID: 10, Sym: 1, Kind: Above, Level: 60})
	waitFor(t, func() bool { return len(c.ids()) == 1 })
	if c.ids()[9] != 1 {
		t.Fatalf("got %v", c.ids())
	}
	if !e.RemoveRule(1, 10) || e.RemoveRule(1, 9) {
		t.Fatal("remove semantics")
	}
	if e.Stats().ActiveRules != 0 {
		t.Fatalf("active %d", e.Stats().ActiveRules)
	}
}

// Every rule must fire exactly once against a brute-force oracle under random walks.
func TestRandomAgainstOracle(t *testing.T) {
	var fired [20000]atomic.Int32
	e := New(8, func(a *Alert) { fired[a.Rule.ID].Add(1) })
	e.Start()
	defer e.Stop()

	r := rand.New(rand.NewPCG(1, 2))
	const nSyms = 50
	rules := make([]Rule, 0, len(fired))
	for id := range uint64(len(fired)) {
		k := Above
		if r.IntN(2) == 0 {
			k = Below
		}
		rule := Rule{ID: id, Sym: uint32(r.IntN(nSyms)), Kind: k, Level: 50 + r.Float64()*100}
		rules = append(rules, rule)
		e.AddRule(rule)
	}
	e.Sync()

	prices := make([][]float64, nSyms)
	in := e.NewIngester()
	price := make([]float64, nSyms)
	for i := range price {
		price[i] = 100
	}
	const nTicks = 200000
	for range nTicks {
		s := r.IntN(nSyms)
		price[s] += r.NormFloat64()
		prices[s] = append(prices[s], price[s])
		in.Push(Tick{Sym: uint32(s), Price: price[s]})
	}
	in.Flush()
	waitFor(t, func() bool { return e.Stats().Ticks == nTicks })

	for _, rule := range rules {
		want := int32(0)
		for _, p := range prices[rule.Sym] {
			if satisfied(rule.Kind, rule.Level, p) {
				want = 1
				break
			}
		}
		if got := fired[rule.ID].Load(); got != want {
			t.Fatalf("rule %+v fired %d times, want %d", rule, got, want)
		}
	}
}

func BenchmarkOnTickNoFire(b *testing.B) {
	e := New(1, func(*Alert) {})
	s := e.shards[0]
	for i := range 1000 {
		s.addRule(Rule{ID: uint64(i), Sym: 1, Kind: Above, Level: 1000 + float64(i)})
		s.addRule(Rule{ID: uint64(i + 1000), Sym: 1, Kind: Below, Level: 1 + float64(i)/100})
	}
	t := Tick{Sym: 1, Price: 500}
	b.ReportAllocs()
	for b.Loop() {
		s.onTick(&t)
	}
}

func BenchmarkOnTickFire(b *testing.B) {
	e := New(1, func(*Alert) {})
	s := e.shards[0]
	t := Tick{Sym: 1, Price: 500}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		s.addRule(Rule{ID: uint64(i), Sym: 1, Kind: Above, Level: 600})
		t.Price = 500
		s.onTick(&t)
		t.Price = 700
		s.onTick(&t)
	}
}

func BenchmarkIngestEndToEnd(b *testing.B) {
	var n atomic.Uint64
	e := New(16, func(*Alert) { n.Add(1) })
	e.Start()
	defer e.Stop()
	const nSyms = 5000
	for i := range nSyms * 20 {
		e.AddRule(Rule{ID: uint64(i), Sym: uint32(i % nSyms), Kind: Above, Level: 1e9})
	}
	in := e.NewIngester()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		in.Push(Tick{Sym: uint32(i % nSyms), Price: float64(i % 997)})
		i++
		if i&1023 == 0 {
			in.Flush()
		}
	}
	in.Flush()
	for e.Stats().Ticks < uint64(i) {
		time.Sleep(10 * time.Microsecond)
	}
}
