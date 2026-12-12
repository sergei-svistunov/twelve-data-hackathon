package symbols

import (
	"sync"
	"sync/atomic"
)

// Registry interns symbol strings to dense uint32 IDs. Hot-path callers use a
// per-goroutine Cache so the registry lock is only taken on first sight of a symbol.
type Registry struct {
	mu    sync.Mutex
	ids   map[string]uint32
	names atomic.Pointer[[]string]
}

func New() *Registry {
	r := &Registry{ids: make(map[string]uint32, 1024)}
	n := make([]string, 0, 1024)
	r.names.Store(&n)
	return r
}

// Intern keys by canonical form; the first-seen spelling becomes the name.
func (r *Registry) Intern(s string) uint32 {
	key := canonical(s)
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
	key := canonical(s)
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
