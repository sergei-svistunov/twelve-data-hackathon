package engine

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"events/app/market"
	"events/app/platform/sqlite"
	"events/app/rule"
)

// histCap bounds the closed candles kept per (symbol, interval), in memory and
// in SQLite; it is what indicators are rebuilt from after a restart.
const histCap = 500

const evalPrefix = "EVAL:"

// persisted reports whether a symbol's candles are stored. EVAL: symbols have
// no other history source; real ones are warmed up from /time_series.
func persisted(symbol string) bool { return strings.HasPrefix(symbol, evalPrefix) }

type closeRec struct {
	ts    int64
	close float64
}

// calcEntry is one calculator shared by all rules of a symbol that use the same
// indicator key; val is refreshed only when a candle closes.
type calcEntry struct {
	ind  *rule.Indicator
	calc market.Calculator
	val  float64
	ok   bool
	refs int
}

func (c *calcEntry) refresh() {
	if c.calc != nil {
		c.val, c.ok = c.calc.Value(c.ind.Output)
	}
}

// ivState holds the candles of one symbol at one interval and the indicators
// computed from its closed candles.
type ivState struct {
	interval string
	symbol   string
	secs     int64
	builder  market.Builder
	hist     []closeRec
	calcs    []*calcEntry

	persist     bool
	dirty       bool
	pending     []market.Candle
	pruneBefore int64

	warming bool
	warmN   int
}

func newIvState(symbol, interval string, secs int64) *ivState {
	return &ivState{symbol: symbol, interval: interval, secs: secs, builder: market.NewBuilder(secs), persist: persisted(symbol)}
}

// load restores the stored candles: the newest row is the candle in progress
// because a candle is only closed by the first tick of the next interval.
func (iv *ivState) load(ctx context.Context, db *sqlite.DB) error {
	rows, err := db.R.QueryContext(ctx,
		`SELECT open_ts, open, high, low, close FROM candles WHERE symbol=? AND interval=? ORDER BY open_ts DESC LIMIT ?`,
		iv.symbol, iv.interval, histCap+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	var cs []market.Candle
	for rows.Next() {
		var c market.Candle
		if err := rows.Scan(&c.TS, &c.Open, &c.High, &c.Low, &c.Close); err != nil {
			return err
		}
		cs = append(cs, c)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(cs) == 0 {
		return nil
	}
	iv.builder.Restore(cs[0])
	for i := len(cs) - 1; i >= 1; i-- {
		iv.hist = append(iv.hist, closeRec{cs[i].TS, cs[i].Close})
	}
	return nil
}

func (iv *ivState) lastTS() int64 {
	if len(iv.hist) == 0 {
		return -1
	}
	return iv.hist[len(iv.hist)-1].ts
}

// onClose records a closed candle and moves every indicator forward.
func (iv *ivState) onClose(c market.Candle) {
	if c.TS <= iv.lastTS() {
		return
	}
	iv.hist = append(iv.hist, closeRec{c.TS, c.Close})
	if len(iv.hist) > histCap {
		iv.pruneBefore = iv.hist[0].ts
		copy(iv.hist, iv.hist[1:])
		iv.hist = iv.hist[:histCap]
	}
	if iv.persist {
		iv.pending = append(iv.pending, c)
	}
	for _, e := range iv.calcs {
		if e.calc != nil {
			e.calc.Push(c.Close)
			e.refresh()
		}
	}
}

func (iv *ivState) replay(e *calcEntry) {
	if e.calc == nil {
		return
	}
	for _, h := range iv.hist {
		e.calc.Push(h.close)
	}
	e.refresh()
}

// seed replaces the closed history with source candles, keeping the locally
// built ones that are newer, and recomputes every indicator.
func (iv *ivState) seed(cs []market.Candle) {
	last := int64(-1)
	if len(cs) > 0 {
		last = cs[len(cs)-1].TS
	}
	merged := make([]closeRec, 0, len(cs)+len(iv.hist))
	for _, c := range cs {
		merged = append(merged, closeRec{c.TS, c.Close})
	}
	for _, h := range iv.hist {
		if h.ts > last {
			merged = append(merged, h)
		}
	}
	if len(merged) > histCap {
		merged = merged[len(merged)-histCap:]
	}
	iv.hist = merged
	for _, e := range iv.calcs {
		if c, err := market.New(e.ind.Name, market.Params(e.ind.Params)); err == nil {
			e.calc = c
			iv.replay(e)
		}
	}
}

const upsertCandle = `INSERT OR REPLACE INTO candles (symbol, interval, open_ts, open, high, low, close) VALUES (?,?,?,?,?,?,?)`

// write stores the candles closed since the last flush plus the one in progress.
func (iv *ivState) write(ctx context.Context, tx *sql.Tx) error {
	put := func(c *market.Candle) error {
		_, err := tx.ExecContext(ctx, upsertCandle, iv.symbol, iv.interval, c.TS, c.Open, c.High, c.Low, c.Close)
		return err
	}
	for i := range iv.pending {
		if err := put(&iv.pending[i]); err != nil {
			return err
		}
	}
	if c, ok := iv.builder.Open(); ok {
		if err := put(&c); err != nil {
			return err
		}
	}
	if iv.pruneBefore != 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM candles WHERE symbol=? AND interval=? AND open_ts<=?`,
			iv.symbol, iv.interval, iv.pruneBefore); err != nil {
			return err
		}
	}
	return nil
}

func (iv *ivState) written() {
	iv.dirty = false
	iv.pending = iv.pending[:0]
	iv.pruneBefore = 0
}

// attach makes sure the symbol has a calculator for ind, replaying the closed
// history into it, and asks for warm-up candles when the history is short.
func (s *shard) attach(sym *symState, ind *rule.Indicator) {
	secs := rule.Intervals[ind.Interval].Seconds
	iv := sym.iv(ind.Interval)
	if iv == nil {
		iv = newIvState(sym.symbol, ind.Interval, secs)
		if iv.persist {
			if err := iv.load(context.Background(), s.e.db); err != nil {
				s.e.log.Error("load candles", "symbol", sym.symbol, "interval", ind.Interval, "err", err)
			}
		}
		sym.ivs = append(sym.ivs, iv)
	}
	if e := sym.byKey[ind.Key]; e != nil {
		e.refs++
		return
	}
	e := &calcEntry{ind: ind, refs: 1}
	var err error
	if e.calc, err = market.New(ind.Name, market.Params(ind.Params)); err != nil {
		s.e.log.Error("indicator", "key", ind.Key, "err", err)
	}
	iv.replay(e)
	iv.calcs = append(iv.calcs, e)
	if sym.byKey == nil {
		sym.byKey = make(map[string]*calcEntry)
	}
	sym.byKey[ind.Key] = e
	s.warmUp(sym, iv, e)
}

func (s *shard) detach(sym *symState, ind *rule.Indicator) {
	e := sym.byKey[ind.Key]
	if e == nil {
		return
	}
	if e.refs--; e.refs > 0 {
		return
	}
	delete(sym.byKey, ind.Key)
	iv := sym.iv(ind.Interval)
	for i, c := range iv.calcs {
		if c == e {
			iv.calcs = append(iv.calcs[:i], iv.calcs[i+1:]...)
			break
		}
	}
	if len(iv.calcs) > 0 {
		return
	}
	for i, x := range sym.ivs {
		if x == iv {
			sym.ivs = append(sym.ivs[:i], sym.ivs[i+1:]...)
			break
		}
	}
	if iv.dirty {
		if err := s.flush(context.Background(), nil); err != nil {
			s.e.log.Error("flush candles", "err", err)
		}
	}
}

type warmup struct {
	symbol, interval string
	candles          []market.Candle
}

const (
	warmAttempts = 3
	warmBackoff  = 5 * time.Second
)

// warmUp fetches history for real symbols in the background and hands the
// result back through the shard's channel, so the tick path never waits.
func (s *shard) warmUp(sym *symState, iv *ivState, e *calcEntry) {
	src := s.e.Candles
	if src == nil || persisted(sym.symbol) || iv.warming {
		return
	}
	n := market.WarmupSize(e.ind.Name, market.Params(e.ind.Params))
	if n <= iv.warmN {
		return
	}
	iv.warming, iv.warmN = true, n
	if !s.e.beginWork() {
		return
	}
	symbol, interval := sym.symbol, iv.interval
	go func() {
		defer s.e.work.Done()
		var cs []market.Candle
		var err error
		for attempt := 0; attempt < warmAttempts; attempt++ {
			if cs, err = src.Candles(s.e.ctx, symbol, interval, n); err == nil {
				break
			}
			s.e.log.Warn("warm-up fetch failed", "symbol", symbol, "interval", interval, "err", err)
			select {
			case <-time.After(warmBackoff << attempt):
			case <-s.e.ctx.Done():
				return
			}
		}
		select {
		case s.in <- warmup{symbol: symbol, interval: interval, candles: cs}:
		case <-s.e.ctx.Done():
		}
	}()
}

func (s *shard) onWarmup(w warmup) {
	sym := s.syms[w.symbol]
	if sym == nil {
		return
	}
	iv := sym.iv(w.interval)
	if iv == nil {
		return
	}
	iv.warming = false
	if w.candles == nil {
		iv.warmN = 0
		return
	}
	iv.seed(w.candles)
	s.e.log.Info("indicators warmed up", "symbol", w.symbol, "interval", w.interval, "candles", len(w.candles))
}
