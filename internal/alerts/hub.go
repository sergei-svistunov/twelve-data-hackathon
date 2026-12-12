package alerts

import (
	"sync"
	"sync/atomic"

	"events/internal/engine"
)

const (
	MaxUsers = 1 << 20
	ringSize = 1 << 14
)

// Event is an alert stamped with a per-user sequence number. Clients resume
// with the last Seq they saw, which gives exactly-once delivery across reconnects.
type Event struct {
	Seq uint64
	engine.Alert
}

type userLog struct {
	mu   sync.Mutex
	seq  uint64
	ring []Event
	subs []*Sub
}

type Hub struct {
	users []atomic.Pointer[userLog]
	// OnPublish runs for every alert after it is logged (e.g. metrics). Called concurrently.
	OnPublish func(e *Event)
}

func NewHub() *Hub {
	return &Hub{users: make([]atomic.Pointer[userLog], MaxUsers)}
}

func (h *Hub) user(id uint32) *userLog {
	p := &h.users[id]
	if u := p.Load(); u != nil {
		return u
	}
	u := &userLog{ring: make([]Event, 16)}
	if p.CompareAndSwap(nil, u) {
		return u
	}
	return p.Load()
}

// Publish is an engine.Sink.
func (h *Hub) Publish(a *engine.Alert) {
	if a.Rule.User >= MaxUsers {
		return
	}
	u := h.user(a.Rule.User)
	u.mu.Lock()
	u.seq++
	if n := uint64(len(u.ring)); u.seq > n && n < ringSize {
		u.grow()
	}
	ev := &u.ring[u.seq&uint64(len(u.ring)-1)]
	ev.Seq = u.seq
	ev.Alert = *a
	for _, s := range u.subs {
		select {
		case s.C <- struct{}{}:
		default:
		}
	}
	if h.OnPublish != nil {
		h.OnPublish(ev)
	}
	u.mu.Unlock()
}

func (u *userLog) grow() {
	old := u.ring
	n := uint64(len(old))
	ring := make([]Event, 2*n)
	for q := u.seq - n; q < u.seq; q++ {
		if q > 0 {
			ring[q&(2*n-1)] = old[q&(n-1)]
		}
	}
	u.ring = ring
}

type Sub struct {
	C      chan struct{}
	u      *userLog
	cursor uint64
}

// Subscribe returns a subscription that will yield all events with Seq > since.
// Subscribe returns nil if user is out of range.
func (h *Hub) Subscribe(user uint32, since uint64) *Sub {
	if user >= MaxUsers {
		return nil
	}
	u := h.user(user)
	s := &Sub{C: make(chan struct{}, 1), u: u, cursor: since}
	u.mu.Lock()
	u.subs = append(u.subs, s)
	if u.seq > since {
		s.C <- struct{}{}
	}
	u.mu.Unlock()
	return s
}

func (s *Sub) Close() {
	u := s.u
	u.mu.Lock()
	for i, x := range u.subs {
		if x == s {
			u.subs = append(u.subs[:i], u.subs[i+1:]...)
			break
		}
	}
	u.mu.Unlock()
}

// Next appends pending events to dst and advances the cursor. lost counts events
// that were overwritten in the ring before this subscriber read them.
func (s *Sub) Next(dst []Event) (out []Event, lost uint64) {
	u := s.u
	u.mu.Lock()
	head := u.seq
	from := s.cursor + 1
	n := uint64(len(u.ring))
	if head >= n && from <= head-n {
		lost = head - n + 1 - from
		from = head - n + 1
	}
	for q := from; q <= head; q++ {
		dst = append(dst, u.ring[q&(n-1)])
	}
	u.mu.Unlock()
	if head > s.cursor {
		s.cursor = head
	}
	return dst, lost
}

func (s *Sub) Cursor() uint64 { return s.cursor }
