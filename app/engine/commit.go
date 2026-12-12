package engine

import (
	"context"
	"database/sql"
	"time"

	"events/app/alert"
	"events/app/rule"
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
	ctx := context.Background()
	t0 := time.Now()
	var alerts, rows int64
	err := e.db.Tx(ctx, func(tx *sql.Tx) error {
		for _, r := range batch {
			for i := range r.alerts {
				if err := alert.Insert(ctx, tx, &r.alerts[i]); err != nil {
					return err
				}
			}
			alerts += int64(len(r.alerts))
			for _, sl := range r.slots {
				if sl.gone {
					continue
				}
				if err := rule.SaveState(ctx, tx, sl.rule.ID, sl.symbol, &sl.st); err != nil {
					return err
				}
				rows++
			}
			for _, iv := range r.ivs {
				if err := iv.write(ctx, tx); err != nil {
					return err
				}
			}
			for _, sym := range r.syms {
				if _, err := tx.ExecContext(ctx, `INSERT INTO symbol_state (symbol, last_ts) VALUES (?,?)
					ON CONFLICT(symbol) DO UPDATE SET last_ts=excluded.last_ts`, sym.symbol, sym.lastTS); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	e.stats.commit.Record(time.Since(t0).Nanoseconds())
	e.stats.commits.Add(1)
	e.stats.alerts.Add(alerts)
	e.stats.stateRows.Add(rows)
	return nil
}
