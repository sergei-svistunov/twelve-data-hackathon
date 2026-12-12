package symbols

import (
	"sync"
	"sync/atomic"
)

// Registry interns symbol strings to dense uint32 IDs. Hot-path callers use a
// per-goroutine Cache so the registry lock is only taken on first sight of a symbol.
type Registry struct {
	canon bool
	mu    sync.Mutex
	ids   map[string]uint32
	names atomic.Pointer[[]string]
}

// New returns an exact-match registry (e.g. for user names).
func New() *Registry {
	r := &Registry{ids: make(map[string]uint32, 1024)}
	n := make([]string, 0, 1024)
	r.names.Store(&n)
	return r
}

// NewSymbols returns a market-symbol registry that merges names the Trie cannot
// tell apart (bytes outside its alphabet); the first-seen spelling becomes the name.
func NewSymbols() *Registry {
	r := New()
	r.canon = true
	return r
}

func (r *Registry) key(s string) string {
	if r.canon {
		return canonical(s)
	}
	return s
}

func (r *Registry) Intern(s string) uint32 {
	key := r.key(s)
	r.mu.Lock()
	id, ok := r.ids[key]
	if !ok {
		old := *r.names.Load()
		id = uint32(len(old))
		r.ids[key] = id
		// Appending never mutates elements visible to readers of the old header.
		n := append(old, s)
		r.names.Store(&n)
	}
	r.mu.Unlock()
	return id
}

func (r *Registry) Get(s string) (uint32, bool) {
	key := r.key(s)
	r.mu.Lock()
	id, ok := r.ids[key]
	r.mu.Unlock()
	return id, ok
}

func (r *Registry) Name(id uint32) string {
	n := *r.names.Load()
	if int(id) < len(n) {
		return n[id]
	}
	return ""
}

func (r *Registry) Len() int { return len(*r.names.Load()) }

func (r *Registry) Names() []string { return *r.names.Load() }

// Cache is a single-goroutine, lock-free front for a Registry.
type Cache struct {
	r   *Registry
	ids map[string]uint32
}

func (r *Registry) NewCache() *Cache {
	return &Cache{r: r, ids: make(map[string]uint32, 1024)}
}

func (c *Cache) ID(b []byte) uint32 {
	if id, ok := c.ids[string(b)]; ok {
		return id
	}
	s := string(b)
	id := c.r.Intern(s)
	c.ids[s] = id
	return id
}
