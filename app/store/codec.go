package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"

	"events/app/market"
	"events/app/rule"
)

// codecVersion is the first byte of every journal record.
const codecVersion = 1

// record is a decoded Batch. Alert values stay JSON, as in the SQLite store:
// they are decoded only when a client reads them.
type record struct {
	Alerts      []alertRec
	RuleStates  []RuleState
	Symbols     []SymbolTS
	Candles     []CandleRow
	Prunes      []Prune
	Daily       []DailyState
	News        []NewsState
	DeleteRules []string
}

type alertRec struct {
	ID, User, Rule, Symbol string
	Trig, Det              int64 // UnixNano
	Vals                   []byte
}

// encodeBatch appends the record of b to dst. It copies everything, so the
// caller may reuse b's slices as soon as it returns.
func encodeBatch(dst []byte, b *Batch) ([]byte, error) {
	e := enc{dst}
	e.byte(codecVersion)
	e.uint(len(b.Alerts))
	for i := range b.Alerts {
		a := &b.Alerts[i]
		vals, err := json.Marshal(a.Values)
		if err != nil {
			return dst, err
		}
		e.str(a.ID)
		e.str(a.UserID)
		e.str(a.RuleID)
		e.str(a.Symbol)
		e.int(a.TriggeredAt.UnixNano())
		e.int(a.DetectedAt.UnixNano())
		e.bytes(vals)
	}
	e.uint(len(b.RuleStates))
	for _, s := range b.RuleStates {
		e.str(s.RuleID)
		e.str(s.Symbol)
		e.bool(s.State.Fired)
		e.bytes(s.State.Prev)
	}
	e.uint(len(b.Symbols))
	for _, s := range b.Symbols {
		e.str(s.Symbol)
		e.int(s.LastTS)
	}
	e.uint(len(b.Candles))
	for _, c := range b.Candles {
		e.str(c.Symbol)
		e.str(c.Interval)
		e.int(c.C.TS)
		e.float(c.C.Open)
		e.float(c.C.High)
		e.float(c.C.Low)
		e.float(c.C.Close)
	}
	e.uint(len(b.Prunes))
	for _, p := range b.Prunes {
		e.str(p.Symbol)
		e.str(p.Interval)
		e.int(p.Before)
	}
	e.uint(len(b.Daily))
	for _, d := range b.Daily {
		e.str(d.RuleID)
		e.str(d.Symbol)
		e.str(d.LastDate)
	}
	e.uint(len(b.News))
	for _, n := range b.News {
		e.str(n.RuleID)
		e.str(n.Symbol)
		e.uint(len(n.Seen))
		for _, id := range n.Seen {
			e.str(id)
		}
	}
	e.uint(len(b.DeleteRules))
	for _, id := range b.DeleteRules {
		e.str(id)
	}
	return e.b, nil
}

var errCorrupt = errors.New("store: corrupt journal record")

// decodeRecord parses a record. Every length is checked against the bytes
// left, so a corrupt record is an error, never a panic or a huge allocation.
func decodeRecord(p []byte) (*record, error) {
	d := dec{b: p}
	if d.byte() != codecVersion {
		return nil, errors.New("store: unknown journal record version")
	}
	r := &record{}
	r.Alerts = make([]alertRec, d.count(8))
	for i := range r.Alerts {
		a := &r.Alerts[i]
		a.ID, a.User, a.Rule, a.Symbol = d.str(), d.str(), d.str(), d.str()
		a.Trig, a.Det = d.int(), d.int()
		a.Vals = d.bytes()
	}
	r.RuleStates = make([]RuleState, d.count(4))
	for i := range r.RuleStates {
		s := &r.RuleStates[i]
		s.RuleID, s.Symbol = d.str(), d.str()
		s.State = rule.State{Fired: d.bool(), Prev: d.bytes()}
	}
	r.Symbols = make([]SymbolTS, d.count(2))
	for i := range r.Symbols {
		r.Symbols[i] = SymbolTS{Symbol: d.str(), LastTS: d.int()}
	}
	r.Candles = make([]CandleRow, d.count(35))
	for i := range r.Candles {
		c := &r.Candles[i]
		c.Symbol, c.Interval = d.str(), d.str()
		c.C = market.Candle{TS: d.int(), Open: d.float(), High: d.float(), Low: d.float(), Close: d.float()}
	}
	r.Prunes = make([]Prune, d.count(3))
	for i := range r.Prunes {
		r.Prunes[i] = Prune{Symbol: d.str(), Interval: d.str(), Before: d.int()}
	}
	r.Daily = make([]DailyState, d.count(3))
	for i := range r.Daily {
		r.Daily[i] = DailyState{RuleID: d.str(), Symbol: d.str(), LastDate: d.str()}
	}
	r.News = make([]NewsState, d.count(3))
	for i := range r.News {
		n := &r.News[i]
		n.RuleID, n.Symbol = d.str(), d.str()
		n.Seen = make([]string, d.count(1))
		for k := range n.Seen {
			n.Seen[k] = d.str()
		}
	}
	r.DeleteRules = make([]string, d.count(1))
	for i := range r.DeleteRules {
		r.DeleteRules[i] = d.str()
	}
	if d.bad || len(d.b) != 0 {
		return nil, errCorrupt
	}
	return r, nil
}

type enc struct{ b []byte }

func (e *enc) byte(v byte) { e.b = append(e.b, v) }
func (e *enc) uint(v int)  { e.b = binary.AppendUvarint(e.b, uint64(v)) }
func (e *enc) int(v int64) { e.b = binary.AppendVarint(e.b, v) }
func (e *enc) float(v float64) {
	e.b = binary.LittleEndian.AppendUint64(e.b, math.Float64bits(v))
}
func (e *enc) str(s string) { e.uint(len(s)); e.b = append(e.b, s...) }
func (e *enc) bytes(s []byte) {
	e.uint(len(s))
	e.b = append(e.b, s...)
}
func (e *enc) bool(v bool) {
	if v {
		e.byte(1)
	} else {
		e.byte(0)
	}
}

// dec reads a record; after the first error every read returns zero values
// and bad is set.
type dec struct {
	b   []byte
	bad bool
}

func (d *dec) fail() { d.bad, d.b = true, nil }

func (d *dec) byte() byte {
	if len(d.b) < 1 {
		d.fail()
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}

func (d *dec) uint() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}

// count reads a number of items each at least minSize bytes long.
func (d *dec) count(minSize int) int {
	v := d.uint()
	if v > uint64(len(d.b)/minSize) {
		d.fail()
		return 0
	}
	return int(v)
}

func (d *dec) int() int64 {
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *dec) float() float64 {
	if len(d.b) < 8 {
		d.fail()
		return 0
	}
	v := math.Float64frombits(binary.LittleEndian.Uint64(d.b))
	d.b = d.b[8:]
	return v
}

func (d *dec) raw() []byte {
	n := d.uint()
	if n > uint64(len(d.b)) {
		d.fail()
		return nil
	}
	v := d.b[:n]
	d.b = d.b[n:]
	return v
}

func (d *dec) str() string { return string(d.raw()) }

func (d *dec) bytes() []byte {
	v := d.raw()
	if v == nil {
		return nil
	}
	return append([]byte(nil), v...)
}

func (d *dec) bool() bool {
	switch d.byte() {
	case 0:
		return false
	case 1:
		return true
	}
	d.fail()
	return false
}
