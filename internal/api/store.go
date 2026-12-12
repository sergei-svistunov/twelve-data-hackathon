package api

import (
	"sync"
	"sync/atomic"
)

const (
	chunkBits = 14
	chunkSize = 1 << chunkBits
	maxChunks = 1 << 14
)

const (
	StatusActive int32 = iota
	StatusFired
	StatusDeleted
)

type RuleInfo struct {
	ID      uint64
	User    string
	UserID  uint32
	Symbol  string
	SymID   uint32
	Kind    string
	Level   float64
	Created int64

	status     atomic.Int32
	firedPrice atomic.Uint64
	firedAt    atomic.Int64
}

type chunk [chunkSize]atomic.Pointer[RuleInfo]

// Store indexes rules by dense ID with lock-free reads, so the alert path can
// mark rules fired without contending on a map lock.
type Store struct {
	next   atomic.Uint64
	chunks [maxChunks]atomic.Pointer[chunk]
	mu     sync.Mutex
	byUser map[uint32][]uint64
}

func NewStore() *Store {
	return &Store{byUser: map[uint32][]uint64{}}
}

func (s *Store) NextID() uint64 { return s.next.Add(1) }

const MaxRules = maxChunks*chunkSize - 1

// Put reports false when the store is full.
func (s *Store) Put(r *RuleInfo) bool {
	ci := r.ID >> chunkBits
	if ci >= maxChunks {
		return false
	}
	c := s.chunks[ci].Load()
	if c == nil {
		nc := new(chunk)
		if s.chunks[ci].CompareAndSwap(nil, nc) {
			c = nc
		} else {
			c = s.chunks[ci].Load()
		}
	}
	c[r.ID&(chunkSize-1)].Store(r)
	s.mu.Lock()
	s.byUser[r.UserID] = append(s.byUser[r.UserID], r.ID)
	s.mu.Unlock()
	return true
}

func (s *Store) Get(id uint64) *RuleInfo {
	ci := id >> chunkBits
	if ci >= maxChunks {
		return nil
	}
	c := s.chunks[ci].Load()
	if c == nil {
		return nil
	}
	return c[id&(chunkSize-1)].Load()
}

func (s *Store) UserRules(user uint32, limit int) []*RuleInfo {
	s.mu.Lock()
	ids := s.byUser[user]
	if len(ids) > limit {
		ids = ids[len(ids)-limit:]
	}
	ids = append([]uint64(nil), ids...)
	s.mu.Unlock()
	out := make([]*RuleInfo, 0, len(ids))
	for i := len(ids) - 1; i >= 0; i-- {
		if r := s.Get(ids[i]); r != nil {
			out = append(out, r)
		}
	}
	return out
}

func (s *Store) Count() uint64 { return s.next.Load() }
