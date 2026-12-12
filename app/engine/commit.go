package engine

import (
	"context"
	"time"

	"events/app/alert"
	"events/app/store"
)

// commitReq is a shard's pending writes. The shard blocks until done, so the
// committer may read the slots and candles it points to without copying.
type commitReq struct {
	alerts []alert.Alert
	slots  []*slot
	ivs    []*ivState
	syms   []*symState
	done   chan error
}

// committer is the only writer of engine state: it takes every request queued
// by the shards and commits them in one transaction, so one fsync covers the
// alerts of many shards.
func (e *Engine) committer() {
	batch := make([]*commitReq, 0, len(e.shards))
	for r := range e.commits {
		batch = append(batch[:0], r)
	more:
		for {
			select {
			case r, ok := <-e.commits:
				if !ok {
					break more
				}
				batch = append(batch, r)
			default:
				break more
			}
		}
		err := e.write(batch)
		for _, r := range batch {
			r.done <- err
		}
		clear(batch)
	}
}

func (e *Engine) write(batch []*commitReq) error {
	t0 := time.Now()
	b := &e.batch
	for _, r := range batch {
		r.fill(b)
	}
	return e.commitBatch(b, t0)
}

// fill adds a shard's pending writes to b.
func (r *commitReq) fill(b *store.Batch) {
	b.Alerts = append(b.Alerts, r.alerts...)
	for _, sl := range r.slots {
		if !sl.gone {
			b.RuleStates = append(b.RuleStates, store.RuleState{RuleID: sl.rule.ID, Symbol: sl.symbol, State: sl.st})
		}
	}
	for _, iv := range r.ivs {
		iv.collect(b)
	}
	for _, sym := range r.syms {
		b.Symbols = append(b.Symbols, store.SymbolTS{Symbol: sym.symbol, LastTS: sym.lastTS})
	}
}

// commitBatch commits b, then empties it for reuse.
func (e *Engine) commitBatch(b *store.Batch, t0 time.Time) error {
	alerts, rows := int64(len(b.Alerts)), int64(len(b.RuleStates))
	err := e.store.Commit(context.Background(), b)
	clear(b.Alerts)
	clear(b.RuleStates)
	clear(b.Symbols)
	clear(b.Candles)
	clear(b.Prunes)
	b.Alerts, b.RuleStates, b.Symbols, b.Candles, b.Prunes = b.Alerts[:0], b.RuleStates[:0], b.Symbols[:0], b.Candles[:0], b.Prunes[:0]
	if err != nil {
		return err
	}
	e.stats.commit.Record(time.Since(t0).Nanoseconds())
	e.stats.commits.Add(1)
	e.stats.alerts.Add(alerts)
	e.stats.stateRows.Add(rows)
	return nil
}
