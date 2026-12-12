package engine

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"events/app/market"
	"events/app/platform/sqlite"
	"events/app/rule"
)

// histCap bounds the closed candles kept per (symbol, interval), in memory and
// in SQLite; it is what indicators are rebuilt from after a restart.
const histCap = market.MaxHistory

const evalPrefix = "EVAL:"

// persisted reports whether a symbol's candles are stored. EVAL: symbols have
// no other history source; real ones are warmed up from /time_series.
func persisted(symbol string) bool { return strings.HasPrefix(symbol, evalPrefix) }

type intervalDef struct {
	name string
	secs int64
}

// intradayIntervals are the candle sizes built for every EVAL: symbol, shortest first.
var intradayIntervals = func() []intervalDef {
	var out []intervalDef
	for name, in := range rule.Intervals {
		if in.Seconds < 86400 {
			out = append(out, intervalDef{name, in.Seconds})
		}
	}
	slices.SortFunc(out, func(a, b intervalDef) int { return int(a.secs - b.secs) })
	return out
}()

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

	warmN int
	// lastTick is the time of the latest tick applied; closedLast the time of
	// the last tick in the latest closed candle, which a correction must not
	// predate.
	lastTick, closedLast int64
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
	defer func() { _ = rows.Close() }()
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

// correct replaces the close of the latest closed candle when a late feed event
// belongs to it and is not older than the tick that set that close, then
// rebuilds the indicators from the corrected history.
func (iv *ivState) correct(ts int64, price float64) bool {
	n := len(iv.hist)
	if n == 0 || iv.builder.Bucket(ts) != iv.hist[n-1].ts || market.Bucket(ts, 60) < market.Bucket(iv.closedLast, 60) {
		return false
	}
	iv.hist[n-1].close = price
	for _, e := range iv.calcs {
		if c, err := market.New(e.ind.Name, market.Params(e.ind.Params)); err == nil {
			e.calc = c
			iv.replay(e)
		}
	}
	return true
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
		// Build on the API's grid from here on; candles closed on the old
		// grid would overlap the fetched ones, so they are dropped.
		if iv.builder.Align(last, iv.lastTick) {
			iv.hist = iv.hist[:0]
		}
	}
	merged := make([]closeRec, 0, len(cs)+len(iv.hist))
	// A shorter warm-up arriving after a longer one must not cut the
	// history back: keep what is older than the fetched candles.
	for _, h := range iv.hist {
		if len(cs) > 0 && h.ts < cs[0].TS {
			merged = append(merged, h)
		}
	}
	merged = append(merged, closesOf(cs)...)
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
			iv.calcs = slices.Delete(iv.calcs, i, i+1)
			break
		}
	}
	if len(iv.calcs) > 0 || iv.persist {
		return
	}
	for i, x := range sym.ivs {
		if x == iv {
			sym.ivs = slices.Delete(sym.ivs, i, i+1)
			break
		}
	}
	s.e.warm.cancel(sym.symbol, iv.interval)
	if iv.dirty {
		s.commit()
	}
}

// warmUp asks for history when this indicator needs more candles than were
// requested for the interval so far.
func (s *shard) warmUp(sym *symState, iv *ivState, e *calcEntry) {
	if s.e.Candles == nil || persisted(sym.symbol) {
		return
	}
	n := market.WarmupSize(e.ind.Name, market.Params(e.ind.Params))
	if n <= iv.warmN {
		return
	}
	iv.warmN = n
	s.e.warm.request(s, sym.symbol, iv.interval, n)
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
	if w.candles == nil {
		iv.warmN = 0
		return
	}
	iv.seed(w.candles)
	s.e.log.Info("indicators warmed up", "symbol", w.symbol, "interval", w.interval, "candles", len(w.candles))
}

// correct applies a late feed event to every interval whose latest closed
// candle it belongs to.
func (s *shard) correct(sym *symState, t *Tick) {
	ts := t.TS.Unix()
	for _, iv := range sym.ivs {
		iv.correct(ts, t.Price)
	}
}

func closesOf(cs []market.Candle) []closeRec {
	out := make([]closeRec, len(cs))
	for i, c := range cs {
		out[i] = closeRec{c.TS, c.Close}
	}
	return out
}
