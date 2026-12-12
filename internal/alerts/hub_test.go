package alerts

import (
	"sync"
	"testing"

	"events/internal/engine"
)

func TestReplayAndResume(t *testing.T) {
	h := NewHub()
	for i := range 5 {
		h.Publish(&engine.Alert{Rule: engine.Rule{ID: uint64(i), User: 3}})
	}
	s := h.Subscribe(3, 2)
	<-s.C
	evs, lost := s.Next(nil)
	if lost != 0 || len(evs) != 3 || evs[0].Seq != 3 || evs[2].Rule.ID != 4 {
		t.Fatalf("%+v lost=%d", evs, lost)
	}
	h.Publish(&engine.Alert{Rule: engine.Rule{ID: 99, User: 3}})
	<-s.C
	evs, _ = s.Next(evs[:0])
	if len(evs) != 1 || evs[0].Seq != 6 {
		t.Fatalf("%+v", evs)
	}
	s.Close()
}

func TestLostWhenRingOverflows(t *testing.T) {
	h := NewHub()
	s := h.Subscribe(1, 0)
	for i := range ringSize + 10 {
		h.Publish(&engine.Alert{Rule: engine.Rule{ID: uint64(i), User: 1}})
	}
	evs, lost := s.Next(nil)
	if lost != 10 || len(evs) != ringSize || evs[0].Seq != 11 {
		t.Fatalf("len=%d lost=%d first=%d", len(evs), lost, evs[0].Seq)
	}
}

func TestConcurrentPublishNoDupNoGap(t *testing.T) {
	h := NewHub()
	s := h.Subscribe(0, 0)
	var wg sync.WaitGroup
	const per, writers = 1000, 8
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range per {
				h.Publish(&engine.Alert{Rule: engine.Rule{ID: uint64(w*per + i)}})
			}
		}()
	}
	seen := map[uint64]bool{}
	var next uint64 = 1
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	var buf []Event
	for len(seen) < per*writers {
		select {
		case <-s.C:
		case <-done:
		}
		buf, _ = s.Next(buf[:0])
		for _, e := range buf {
			if e.Seq != next || seen[e.Rule.ID] {
				t.Fatalf("seq %d want %d dup=%v", e.Seq, next, seen[e.Rule.ID])
			}
			seen[e.Rule.ID] = true
			next++
		}
	}
}

func BenchmarkPublish(b *testing.B) {
	h := NewHub()
	s := h.Subscribe(1, 0)
	a := &engine.Alert{Rule: engine.Rule{User: 1}}
	b.ReportAllocs()
	for b.Loop() {
		h.Publish(a)
	}
	s.Close()
}
