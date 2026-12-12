package symbols

import (
	"bufio"
	"compress/gzip"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"testing"
)

var (
	tdOnce sync.Once
	tdKeys [][]byte
)

// realSymbols returns the distinct Twelve Data symbols (stocks, etfs, forex, crypto, indices).
func realSymbols(tb testing.TB) [][]byte {
	tdOnce.Do(func() {
		f, err := os.Open("testdata/td_symbols.txt.gz")
		if err != nil {
			tb.Fatal(err)
		}
		defer f.Close()
		g, err := gzip.NewReader(f)
		if err != nil {
			tb.Fatal(err)
		}
		sc := bufio.NewScanner(g)
		for sc.Scan() {
			tdKeys = append(tdKeys, []byte(sc.Text()))
		}
	})
	return tdKeys
}

func TestTrieRoundTripRealSymbols(t *testing.T) {
	keys := realSymbols(t)
	if len(keys) < 190000 {
		t.Fatalf("only %d keys", len(keys))
	}
	r := NewSymbols()
	tr := r.NewTrie()
	ids := make(map[uint32]string, len(keys))
	for _, k := range keys {
		id, ok := tr.ID(k)
		if !ok {
			t.Fatalf("rejected %q", k)
		}
		if prev, dup := ids[id]; dup {
			t.Fatalf("%q and %q share id %d", prev, k, id)
		}
		ids[id] = string(k)
	}
	other := r.NewTrie()
	for _, k := range keys {
		id, ok := tr.Lookup(k)
		if !ok || r.Name(id) != string(k) {
			t.Fatalf("lookup %q -> %d %v (%q)", k, id, ok, r.Name(id))
		}
		if id2, _ := other.ID(k); id2 != id {
			t.Fatalf("second trie gave %d for %q, want %d", id2, k, id)
		}
	}
	t.Logf("%d symbols, %d nodes, %.1f MiB arena", len(keys), tr.Nodes(), float64(len(tr.arena)*4)/(1<<20))
}

func TestTrieEdgeCases(t *testing.T) {
	r := NewSymbols()
	tr := r.NewTrie()
	for _, bad := range []string{"", string(make([]byte, MaxLen+1))} {
		if _, ok := tr.ID([]byte(bad)); ok {
			t.Fatalf("accepted len %d", len(bad))
		}
	}
	a, _ := tr.ID([]byte("F"))
	b, _ := tr.ID([]byte("FF"))
	c, _ := tr.ID([]byte("FFF"))
	if a == b || b == c || a == c {
		t.Fatal("prefixes collided")
	}
	if _, ok := tr.Lookup([]byte("FFFF")); ok {
		t.Fatal("phantom hit on extension")
	}
	if _, ok := tr.Lookup([]byte("G")); ok {
		t.Fatal("phantom hit on 1-byte")
	}
	x, _ := tr.ID([]byte("AOL"))
	y, _ := tr.ID([]byte("AOl"))
	if x == y {
		t.Fatal("case folded")
	}
	// Unknown bytes share the placeholder slot and therefore one ID, in the trie and registry alike.
	p, _ := tr.ID([]byte("A$B"))
	q, _ := tr.ID([]byte("A%B"))
	if p != q || r.Intern("A^B") != p || r.Name(p) != "A$B" {
		t.Fatalf("placeholder merge: %d %d %q", p, q, r.Name(p))
	}
	if id, ok := tr.ID([]byte(string(make([]byte, MaxLen)))); !ok || r.Name(id) != string(make([]byte, MaxLen)) {
		t.Fatal("max-length symbol")
	}
}

type lookuper interface{ id([]byte) uint32 }

type mapImpl struct{ c *Cache }

func (m mapImpl) id(b []byte) uint32 { return m.c.ID(b) }

type trieImpl struct{ t *Trie }

func (t trieImpl) id(b []byte) uint32 { id, _ := t.t.ID(b); return id }

func impls(r *Registry) []struct {
	name string
	l    lookuper
} {
	return []struct {
		name string
		l    lookuper
	}{{"map", mapImpl{r.NewCache()}}, {"trie", trieImpl{r.NewTrie()}}}
}

// access sequence of length 1<<16 over keys, uniform or Zipf-skewed, in shuffled key order.
func sequence(keys [][]byte, zipf bool) [][]byte {
	rng := rand.New(rand.NewPCG(42, 1))
	perm := rng.Perm(len(keys))
	seq := make([][]byte, 1<<16)
	var z *rand.Zipf
	if zipf {
		z = rand.NewZipf(rng, 1.1, 1, uint64(len(keys)-1))
	}
	for i := range seq {
		var k int
		if zipf {
			k = int(z.Uint64())
		} else {
			k = rng.IntN(len(keys))
		}
		seq[i] = keys[perm[k]]
	}
	return seq
}

func benchLookup(b *testing.B, keys [][]byte, zipf bool) {
	seq := sequence(keys, zipf)
	for _, im := range impls(NewSymbols()) {
		for _, k := range keys {
			im.l.id(k)
		}
		b.Run("impl="+im.name, func(b *testing.B) {
			// Direct calls rather than through the interface, so the bench measures the structure.
			var f func([]byte) uint32
			switch v := im.l.(type) {
			case mapImpl:
				f = v.c.ID
			case trieImpl:
				f = func(k []byte) uint32 { id, _ := v.t.Lookup(k); return id }
			}
			b.ReportAllocs()
			i := 0
			var sink uint32
			for b.Loop() {
				sink += f(seq[i&(len(seq)-1)])
				i++
			}
			_ = sink
		})
	}
}

func BenchmarkUniform(b *testing.B) {
	keys := realSymbols(b)
	for _, n := range []int{100, 10000, len(keys)} {
		b.Run("n="+strconv.Itoa(n), func(b *testing.B) { benchLookup(b, keys[:n], false) })
	}
}

func BenchmarkZipf(b *testing.B) {
	keys := realSymbols(b)
	for _, n := range []int{10000, len(keys)} {
		b.Run("n="+strconv.Itoa(n), func(b *testing.B) { benchLookup(b, keys[:n], true) })
	}
}

// BenchmarkInsert measures first sight of a new symbol, including the registry mutex+map.
func BenchmarkInsert(b *testing.B) {
	keys := realSymbols(b)
	for _, name := range []string{"map", "trie"} {
		b.Run("impl="+name, func(b *testing.B) {
			var l lookuper
			reset := func() {
				r := NewSymbols()
				if name == "map" {
					l = mapImpl{r.NewCache()}
				} else {
					l = trieImpl{r.NewTrie()}
				}
			}
			reset()
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				if i == len(keys) {
					b.StopTimer()
					reset()
					i = 0
					b.StartTimer()
				}
				l.id(keys[i])
				i++
			}
		})
	}
}

func TestExactRegistryDoesNotMerge(t *testing.T) {
	r := New()
	if r.Intern("bob$") == r.Intern("bob%") {
		t.Fatal("exact registry merged distinct names")
	}
}
