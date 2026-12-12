package symbols

const (
	MaxLen = 32
	// K slots per node: terminal, A-Z, a-z, 0-9, ". / - space @ & _ !", ':', placeholder.
	K         = 73
	slotTerm  = 0
	slotOther = K - 1
)

var slotOf = func() (t [256]uint8) {
	for i := range t {
		t[i] = slotOther
	}
	for c := 'A'; c <= 'Z'; c++ {
		t[c] = uint8(1 + c - 'A')
	}
	for c := 'a'; c <= 'z'; c++ {
		t[c] = uint8(27 + c - 'a')
	}
	for c := '0'; c <= '9'; c++ {
		t[c] = uint8(53 + c - '0')
	}
	for i, c := range []byte("./- @&_!:") {
		t[c] = uint8(63 + i)
	}
	return t
}()

// Trie maps symbol bytes to registry IDs in O(len) with one array load per byte
// after a 2-byte jump table. Single-goroutine: one per feed connection.
//
// Node n occupies arena[n*K : n*K+K]; slot 0 holds ID+1 for a symbol ending at n.
// Node 0 is an all-zero sink, so a missing child walks to 0 and stays there,
// which keeps the lookup loop branch-free.
type Trie struct {
	r     *Registry
	jump  []uint32 // [first*K+second] -> node; [first*K+slotTerm] -> ID+1 of a 1-byte symbol
	arena []uint32
	nodes int
}

// NewTrie panics unless r came from NewSymbols: the trie merges placeholder
// bytes, and an exact-match registry would hand out IDs inconsistent with that.
func (r *Registry) NewTrie() *Trie {
	if !r.canon {
		panic("symbols: NewTrie requires a NewSymbols registry")
	}
	return &Trie{r: r, jump: make([]uint32, K*K), arena: make([]uint32, K*1024), nodes: 1}
}

func (t *Trie) Lookup(b []byte) (uint32, bool) {
	if len(b) == 0 || len(b) > MaxLen {
		return 0, false
	}
	var v uint32
	if len(b) == 1 {
		v = t.jump[int(slotOf[b[0]])*K]
	} else {
		n := int(t.jump[int(slotOf[b[0]])*K+int(slotOf[b[1]])])
		arena := t.arena
		for _, c := range b[2:] {
			n = int(arena[n*K+int(slotOf[c])])
		}
		v = arena[n*K]
	}
	return v - 1, v != 0
}

// ID returns the symbol's registry ID, inserting it on first sight. ok is false
// for empty or over-long symbols.
func (t *Trie) ID(b []byte) (id uint32, ok bool) {
	if id, ok = t.Lookup(b); ok {
		return id, true
	}
	if len(b) == 0 || len(b) > MaxLen {
		return 0, false
	}
	id = t.r.Intern(string(b))
	t.insert(b, id)
	return id, true
}

func (t *Trie) insert(b []byte, id uint32) {
	j := int(slotOf[b[0]]) * K
	if len(b) == 1 {
		t.jump[j] = id + 1
		return
	}
	j += int(slotOf[b[1]])
	n := int(t.jump[j])
	if n == 0 {
		n = t.newNode()
		t.jump[j] = uint32(n)
	}
	for _, c := range b[2:] {
		i := n*K + int(slotOf[c])
		next := int(t.arena[i])
		if next == 0 {
			next = t.newNode()
			t.arena[i] = uint32(next)
		}
		n = next
	}
	t.arena[n*K+slotTerm] = id + 1
}

func (t *Trie) newNode() int {
	n := t.nodes
	t.nodes++
	if need := t.nodes * K; need > len(t.arena) {
		grown := make([]uint32, 2*len(t.arena))
		copy(grown, t.arena)
		t.arena = grown
	}
	return n
}

func (t *Trie) Nodes() int { return t.nodes - 1 }

// canonical returns the key under which the trie would merge s: bytes that map to
// the placeholder slot are indistinguishable, so the registry must merge them too,
// or two tries could assign different IDs depending on arrival order.
func canonical(s string) string {
	for i := 0; i < len(s); i++ {
		if slotOf[s[i]] == slotOther {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if slotOf[b[j]] == slotOther {
					b[j] = 0xFF
				}
			}
			return string(b)
		}
	}
	return s
}
