// Package market builds candles from ticks and computes price indicators on
// closed candles incrementally. It is pure: no I/O besides the Twelve Data
// adapter in tdsource.go.
package market

import "context"

// Candle is an OHLC bar; TS is the UTC unix-second start of its interval.
type Candle struct {
	TS                     int64
	Open, High, Low, Close float64
}

// CandleSource returns the most recent closed candles of a symbol, oldest first.
type CandleSource interface {
	Candles(ctx context.Context, symbol, interval string, n int) ([]Candle, error)
}

// Builder aggregates ticks into UTC-aligned candles of a fixed length. A candle
// is closed by the first tick of a later interval, so time only advances with
// tick timestamps.
type Builder struct {
	secs int64
	// off shifts the bucket grid: the API starts some candles off the UTC
	// grid, e.g. a stock's 1h candles at :30 (09:30 ET).
	off int64
	cur Candle
	has bool
}

func NewBuilder(intervalSeconds int64) Builder { return Builder{secs: intervalSeconds} }

// Bucket is the start of the interval containing ts.
func Bucket(ts, secs int64) int64 { return ts - ts%secs }

// Update applies a tick. When the tick opens a new interval it returns the
// candle that just closed. Ticks older than the open candle are ignored.
func (b *Builder) Update(ts int64, price float64) (closed Candle, ok bool) {
	bk := b.Bucket(ts)
	switch {
	case !b.has:
		b.cur, b.has = Candle{TS: bk, Open: price, High: price, Low: price, Close: price}, true
	case bk == b.cur.TS:
		if price > b.cur.High {
			b.cur.High = price
		}
		if price < b.cur.Low {
			b.cur.Low = price
		}
		b.cur.Close = price
	case bk > b.cur.TS:
		closed, ok = b.cur, true
		b.cur = Candle{TS: bk, Open: price, High: price, Low: price, Close: price}
	}
	return closed, ok
}

// Bucket is the start of the interval containing ts on this builder's grid.
func (b *Builder) Bucket(ts int64) int64 { return Bucket(ts-b.off, b.secs) + b.off }

// Align moves the grid so that a candle starts at start, the way the API's
// candles do. It reports whether the grid changed; the candle in progress is
// then re-keyed to the bucket of last, its latest tick.
func (b *Builder) Align(start, last int64) bool {
	off := (start%b.secs + b.secs) % b.secs
	if off == b.off {
		return false
	}
	b.off = off
	if b.has {
		b.cur.TS = b.Bucket(last)
	}
	return true
}

// Open returns the candle in progress.
func (b *Builder) Open() (Candle, bool) { return b.cur, b.has }

// Restore sets the candle in progress, e.g. after a restart.
func (b *Builder) Restore(c Candle) { b.cur, b.has = c, true }
