package store

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"events/app/alert"
	"events/app/market"
	"events/app/platform/journal"
	"events/app/rule"
)

// JournalOptions configures a journal store.
type JournalOptions struct {
	Dir         string
	SegmentSize int64
	// Preallocate zero-fills each new segment so appends sync data only.
	Preallocate bool
	// SyncEvery, when positive, acknowledges a commit once it is written and
	// syncs in the background at this interval. A commit then survives the
	// death of the process (kill -9) as before, but the last interval of
	// acknowledged commits can be lost on power failure. Zero syncs before
	// every acknowledgement.
	SyncEvery time.Duration
	// OnFail is called once when a write or sync fails. The journal then
	// refuses every commit: what reached the disk is unknown, so the process
	// should stop and recover on restart.
	OnFail func(error)
}

// Grouping is a Store whose Commit is safe to call from many goroutines at
// once and groups concurrent commits itself (one fsync for many). Callers
// then commit from their own goroutines, so encoding runs in parallel,
// instead of funnelling every batch through one committer.
type Grouping interface {
	Store
	GroupsCommits()
}

func (*Journal) GroupsCommits() {}

// Journal is a Store that appends each Batch as one record to an
// append-only journal and keeps the state in memory; alerts stay in the
// journal and memory holds only where they are (24 bytes per alert). One
// writer goroutine appends the records queued since its last write with a
// single fsync (group commit), applies them, then acknowledges them, so an
// acknowledged batch is durable and visible. Startup replays the whole
// journal through the same apply.
type Journal struct {
	j      *journal.Journal
	reqs   chan *jreq
	stop   chan struct{}
	done   chan struct{}
	onFail func(error)

	mu  sync.RWMutex
	mem memState
	err error
	dec decoder // the writer's, reused for every record

	bytes atomic.Uint64
	segs  atomic.Int64
}

type jreq struct {
	payload []byte
	done    chan error
}

type pair struct{ a, b string }

type memState struct {
	rules   byRule[rule.State]
	symbols map[string]int64
	candles map[pair][]market.Candle // ascending by TS
	daily   byRule[string]
	news    byRule[[]string]
	alerts  map[string][]alertRef // per user, in commit order
}

// byRule keeps per-(rule, symbol) state grouped by rule, so deleting a rule
// touches only its own entries.
type byRule[V any] map[string]map[string]V

func (m byRule[V]) set(id, symbol string, v V) {
	syms := m[id]
	if syms == nil {
		syms = map[string]V{}
		m[id] = syms
	}
	syms[symbol] = v
}

// alertRef locates an alert: record LSN and index in the record's alerts.
type alertRef struct {
	det int64
	lsn uint64
	idx uint32
}

// maxGroup bounds the records written with one fsync.
const maxGroup = 1024

func OpenJournal(opts JournalOptions) (*Journal, error) {
	s := &Journal{
		reqs: make(chan *jreq, maxGroup), stop: make(chan struct{}), done: make(chan struct{}), onFail: opts.OnFail,
		mem: memState{
			rules: byRule[rule.State]{}, symbols: map[string]int64{}, candles: map[pair][]market.Candle{},
			daily: byRule[string]{}, news: byRule[[]string]{}, alerts: map[string][]alertRef{},
		},
	}
	var replay decoder
	j, err := journal.Open(opts.Dir, journal.Options{SegmentSize: opts.SegmentSize, Preallocate: opts.Preallocate, DeferSync: opts.SyncEvery > 0}, func(lsn uint64, p []byte) error {
		r, err := replay.decode(p, false)
		if err != nil {
			return fmt.Errorf("journal record at %d: %w", lsn, err)
		}
		s.mem.apply(r, lsn)
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.j = j
	s.stat()
	// Replay leaves hundreds of MB of garbage per GB of journal; hand it back
	// now instead of carrying it as RSS.
	debug.FreeOSMemory()
	go s.writer(opts.SyncEvery)
	return s, nil
}

func (s *Journal) Commit(ctx context.Context, b *Batch) error {
	if b.Empty() {
		return nil
	}
	buf := payloadPool.Get().(*[]byte)
	p, err := encodeBatch((*buf)[:0], b)
	if err != nil {
		payloadPool.Put(buf)
		return err
	}
	if len(p) > journal.DefaultMaxRecord {
		// Retrying cannot succeed (the pending batch only grows): stop.
		err := fmt.Errorf("store: batch of %d bytes exceeds the %d-byte record limit", len(p), journal.DefaultMaxRecord)
		s.fail(err)
		return err
	}
	r := &jreq{payload: p, done: make(chan error, 1)}
	select {
	case s.reqs <- r:
	case <-s.stop:
		return errors.New("store: journal closed")
	case <-ctx.Done():
		return ctx.Err()
	}
	// Once queued the batch may be written whatever the caller's context
	// says, so wait for the outcome: an error must mean it was not committed,
	// or a caller that retries would write it twice.
	select {
	case err := <-r.done:
		// The writer is done with the payload: decoding copies what it keeps.
		*buf = p
		payloadPool.Put(buf)
		return err
	case <-s.done:
		select {
		case err := <-r.done: // written just before the writer stopped
			return err
		default:
			return errors.New("store: journal closed")
		}
	}
}

// payloadPool reuses record buffers between commits.
var payloadPool = sync.Pool{New: func() any { return new([]byte) }}

func (s *Journal) stat() {
	b, n := s.j.Stats()
	s.bytes.Store(b)
	s.segs.Store(int64(n))
}

func (s *Journal) writer(syncEvery time.Duration) {
	defer close(s.done)
	group := make([]*jreq, 0, maxGroup)
	payloads := make([][]byte, 0, maxGroup)
	var syncTick <-chan time.Time
	if syncEvery > 0 {
		t := time.NewTicker(syncEvery)
		defer t.Stop()
		syncTick = t.C
	}
	for {
		select {
		case r := <-s.reqs:
			group = append(group[:0], r)
		case <-syncTick:
			if s.failed() == nil {
				if err := s.j.Sync(); err != nil {
					s.fail(err)
				}
			}
			continue
		case <-s.stop:
			return
		}
	more:
		for len(group) < maxGroup {
			select {
			case r := <-s.reqs:
				group = append(group, r)
			default:
				break more
			}
		}
		payloads = payloads[:0]
		for _, r := range group {
			payloads = append(payloads, r.payload)
		}
		err := s.failed()
		var lsns []uint64
		if err == nil {
			if lsns, _, err = s.j.Append(payloads); err != nil {
				s.fail(err)
			}
			s.stat()
		}
		if err == nil {
			s.mu.Lock()
			for i, r := range group {
				rec, derr := s.dec.decode(r.payload, false)
				if derr != nil {
					err = derr
					break
				}
				s.mem.apply(rec, lsns[i])
			}
			s.mu.Unlock()
			if err != nil {
				s.fail(err) // written but not applicable: a bug, stop rather than diverge
			}
		}
		for _, r := range group {
			r.done <- err
		}
		clear(group)
	}
}

func (s *Journal) failed() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.err
}

func (s *Journal) fail(err error) {
	s.mu.Lock()
	first := s.err == nil
	if first {
		s.err = fmt.Errorf("store: journal failed, restart to recover: %w", err)
	}
	s.mu.Unlock()
	if first && s.onFail != nil {
		s.onFail(err)
	}
}

// apply is the one state transition, for live commits and for replay.
func (m *memState) apply(r *record, lsn uint64) {
	for _, id := range r.DeleteRules {
		delete(m.rules, id)
		delete(m.daily, id)
		delete(m.news, id)
	}
	for i, a := range r.Alerts {
		m.alerts[a.User] = append(m.alerts[a.User], alertRef{det: a.Det, lsn: lsn, idx: uint32(i)})
	}
	for _, st := range r.RuleStates {
		m.rules.set(st.RuleID, st.Symbol, st.State)
	}
	for _, sy := range r.Symbols {
		m.symbols[sy.Symbol] = sy.LastTS
	}
	for _, c := range r.Candles {
		k := pair{c.Symbol, c.Interval}
		m.candles[k] = upsertCandle(m.candles[k], c.C)
	}
	for _, p := range r.Prunes {
		k := pair{p.Symbol, p.Interval}
		cs := m.candles[k]
		i := sort.Search(len(cs), func(i int) bool { return cs[i].TS > p.Before })
		if i == len(cs) {
			delete(m.candles, k)
		} else if i > 0 {
			m.candles[k] = cs[:copy(cs, cs[i:])]
		}
	}
	for _, d := range r.Daily {
		m.daily.set(d.RuleID, d.Symbol, d.LastDate)
	}
	for _, n := range r.News {
		m.news.set(n.RuleID, n.Symbol, n.Seen)
	}
}

func upsertCandle(cs []market.Candle, c market.Candle) []market.Candle {
	if n := len(cs); n == 0 || cs[n-1].TS < c.TS {
		return append(cs, c)
	}
	i := sort.Search(len(cs), func(i int) bool { return cs[i].TS >= c.TS })
	if cs[i].TS == c.TS {
		cs[i] = c
		return cs
	}
	return slices.Insert(cs, i, c)
}

func (s *Journal) Load(context.Context) (*State, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := &State{}
	for id, syms := range s.mem.rules {
		for sym, v := range syms {
			st.RuleStates = append(st.RuleStates, RuleState{RuleID: id, Symbol: sym, State: rule.State{Fired: v.Fired, Prev: slices.Clone(v.Prev)}})
		}
	}
	for sym, ts := range s.mem.symbols {
		st.Symbols = append(st.Symbols, SymbolTS{Symbol: sym, LastTS: ts})
	}
	for id, syms := range s.mem.daily {
		for sym, v := range syms {
			st.Daily = append(st.Daily, DailyState{RuleID: id, Symbol: sym, LastDate: v})
		}
	}
	for id, syms := range s.mem.news {
		for sym, v := range syms {
			st.News = append(st.News, NewsState{RuleID: id, Symbol: sym, Seen: slices.Clone(v)})
		}
	}
	return st, nil
}

func (s *Journal) Candles(_ context.Context, symbol, interval string, n int) ([]market.Candle, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cs := s.mem.candles[pair{symbol, interval}]
	if n >= 0 && len(cs) > n {
		cs = cs[len(cs)-n:]
	}
	return slices.Clone(cs), nil
}

func (s *Journal) AlertsSince(_ context.Context, user string, since time.Time) ([]alert.Alert, error) {
	from := since.UnixNano()
	s.mu.RLock()
	var refs []alertRef
	for _, a := range s.mem.alerts[user] {
		if a.det >= from {
			refs = append(refs, a)
		}
	}
	s.mu.RUnlock()
	// Commit order breaks ties: the per-user list is in commit order.
	sort.SliceStable(refs, func(i, j int) bool { return refs[i].det < refs[j].det })
	out := make([]alert.Alert, len(refs))
	// Alerts of one record are adjacent, so one decoded record is enough.
	var recAlerts []alertRec
	var rlsn uint64
	for i, ref := range refs {
		if recAlerts == nil || rlsn != ref.lsn {
			p, err := s.j.ReadAt(ref.lsn)
			if err != nil {
				return nil, err
			}
			if recAlerts, err = decodeAlerts(p); err != nil {
				return nil, err
			}
			rlsn = ref.lsn
		}
		if int(ref.idx) >= len(recAlerts) {
			return nil, fmt.Errorf("store: journal record at %d has no alert %d", ref.lsn, ref.idx)
		}
		a := recAlerts[ref.idx]
		out[i] = alert.Alert{ID: a.ID, UserID: a.User, RuleID: a.Rule, Symbol: a.Symbol,
			TriggeredAt: time.Unix(0, a.Trig).UTC(), DetectedAt: time.Unix(0, a.Det).UTC(), Stored: a.Vals}
	}
	return out, nil
}

// Stats reports the journal size and segment count.
func (s *Journal) Stats() (bytes uint64, segments int) {
	return s.bytes.Load(), int(s.segs.Load())
}

func (s *Journal) Close() error {
	select {
	case <-s.stop:
		return nil
	default:
	}
	close(s.stop)
	<-s.done
	return s.j.Close()
}
