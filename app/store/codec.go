package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"sync"

	"events/app/market"
	"events/app/rule"
)

// codecVersion is the first byte of every journal record. A record is the
// version, a table of the distinct strings it uses (symbols, intervals, rule
// ids repeat many times per batch), then the batch with strings as indexes
// into that table.
const codecVersion = 2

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
	e := encPool.Get().(*enc)
	defer e.release()
	e.uint(len(b.Alerts))
	for i := range b.Alerts {
		a := &b.Alerts[i]
		vals, err := appendValues(e.vals[:0], a.Values)
		if err != nil {
			return dst, err
		}
		e.vals = vals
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
	// The open candles of one symbol's intervals share most values (close
	// always), so a candle holds its time as a delta and, behind a bit mask,
	// only the prices that differ from the previous candle's.
	e.uint(len(b.Candles))
	var prev market.Candle
	for _, c := range b.Candles {
		e.str(c.Symbol)
		e.str(c.Interval)
		e.int(c.C.TS - prev.TS)
		cur, was := ohlc(c.C), ohlc(prev)
		mask := byte(0)
		for k := range cur {
			if math.Float64bits(cur[k]) != math.Float64bits(was[k]) {
				mask |= 1 << k
			}
		}
		e.byte(mask)
		for k := range cur {
			if mask&(1<<k) != 0 {
				e.float(cur[k])
			}
		}
		prev = c.C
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
	head := enc{b: append(dst, codecVersion)}
	head.uint(len(e.strs))
	for _, s := range e.strs {
		head.uint(len(s))
		head.b = append(head.b, s...)
	}
	return append(head.b, e.b...), nil
}

var errCorrupt = errors.New("store: corrupt journal record")

// decodeRecord parses a record. Every length is checked against the bytes
// left, so a corrupt record is an error, never a panic or a huge allocation.
func decodeRecord(p []byte) (*record, error) {
	var sc decoder
	return sc.decode(p, true)
}

// decodeAlerts parses only the alerts section, in full: what a read of
// alerts needs from a record.
func decodeAlerts(p []byte) ([]alertRec, error) {
	var sc decoder
	sc.alertsOnly = true
	r, err := sc.decode(p, true)
	if err != nil {
		return nil, err
	}
	return r.Alerts, nil
}

// decoder parses what apply needs when not full: of the alerts only the
// user and the detection time (the rest is read back from the journal), and
// strings only for the table entries used. It reuses its slices from one
// record to the next: the record it returns is valid until the next call. Strings, Prev and Seen are
// always fresh, so state taken from a record may be kept.
type decoder struct {
	d          dec
	r          record
	alertsOnly bool
}

func resize[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

func (sc *decoder) decode(p []byte, full bool) (*record, error) {
	d := &sc.d
	*d = dec{b: p, tab: d.tab[:0], strs: d.strs[:0]}
	if d.byte() != codecVersion {
		return nil, errors.New("store: unknown journal record version")
	}
	d.tab = resize(d.tab, d.count(1))
	d.strs = resize(d.strs, len(d.tab))
	clear(d.strs)
	for i := range d.tab {
		d.tab[i] = d.raw()
	}
	r := &sc.r
	r.Alerts = resize(r.Alerts, d.count(8))
	for i := range r.Alerts {
		a := &r.Alerts[i]
		if full {
			a.ID, a.User, a.Rule, a.Symbol = d.str(), d.str(), d.str(), d.str()
			a.Trig, a.Det = d.int(), d.int()
			a.Vals = d.bytes()
			continue
		}
		d.ref()
		a.User = d.str()
		d.ref()
		d.ref()
		d.int()
		a.Det = d.int()
		d.raw()
	}
	if sc.alertsOnly {
		if d.bad {
			return nil, errCorrupt
		}
		return r, nil
	}
	r.RuleStates = resize(r.RuleStates, d.count(4))
	for i := range r.RuleStates {
		s := &r.RuleStates[i]
		s.RuleID, s.Symbol = d.str(), d.str()
		s.State = rule.State{Fired: d.bool(), Prev: d.bytes()}
	}
	r.Symbols = resize(r.Symbols, d.count(2))
	for i := range r.Symbols {
		r.Symbols[i] = SymbolTS{Symbol: d.str(), LastTS: d.int()}
	}
	r.Candles = resize(r.Candles, d.count(4))
	var prev market.Candle
	for i := range r.Candles {
		c := &r.Candles[i]
		c.Symbol, c.Interval = d.str(), d.str()
		ts := prev.TS + d.int()
		v := ohlc(prev)
		mask := d.byte()
		if mask > 0x0f {
			d.fail()
		}
		for k := range v {
			if mask&(1<<k) != 0 {
				v[k] = d.float()
			}
		}
		c.C = market.Candle{TS: ts, Open: v[0], High: v[1], Low: v[2], Close: v[3]}
		prev = c.C
	}
	r.Prunes = resize(r.Prunes, d.count(3))
	for i := range r.Prunes {
		r.Prunes[i] = Prune{Symbol: d.str(), Interval: d.str(), Before: d.int()}
	}
	r.Daily = resize(r.Daily, d.count(3))
	for i := range r.Daily {
		r.Daily[i] = DailyState{RuleID: d.str(), Symbol: d.str(), LastDate: d.str()}
	}
	r.News = resize(r.News, d.count(3))
	for i := range r.News {
		n := &r.News[i]
		n.RuleID, n.Symbol = d.str(), d.str()
		n.Seen = make([]string, d.count(1))
		for k := range n.Seen {
			n.Seen[k] = d.str()
		}
	}
	r.DeleteRules = resize(r.DeleteRules, d.count(1))
	for i := range r.DeleteRules {
		r.DeleteRules[i] = d.str()
	}
	if d.bad || len(d.b) != 0 {
		return nil, errCorrupt
	}
	return r, nil
}

func ohlc(c market.Candle) [4]float64 { return [4]float64{c.Open, c.High, c.Low, c.Close} }

type enc struct {
	b    []byte
	strs []string
	idx  map[string]int
	vals []byte
}

// encPool keeps encoders: their buffers and string index are reused by the
// next commit instead of reallocated.
var encPool = sync.Pool{New: func() any { return &enc{idx: map[string]int{}} }}

func (e *enc) release() {
	clear(e.strs) // do not keep the caller's strings alive
	e.b, e.strs, e.vals = e.b[:0], e.strs[:0], e.vals[:0]
	clear(e.idx)
	encPool.Put(e)
}

// appendValues appends the JSON of an alert's values, byte for byte what
// json.Marshal writes. Values are numbers in practice (price, operands), so
// those are formatted directly; anything else goes through json.Marshal.
func appendValues(dst []byte, v map[string]any) ([]byte, error) {
	if len(v) > 8 {
		return appendMarshal(dst, v)
	}
	var keys [8]string
	n := 0
	for k, x := range v {
		f, ok := x.(float64)
		if !ok || !plainKey(k) || math.IsNaN(f) || math.IsInf(f, 0) {
			return appendMarshal(dst, v)
		}
		keys[n] = k
		n++
	}
	slices.Sort(keys[:n])
	dst = append(dst, '{')
	for i, k := range keys[:n] {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, '"')
		dst = append(dst, k...)
		dst = append(dst, '"', ':')
		dst = appendJSONFloat(dst, v[k].(float64))
	}
	return append(dst, '}'), nil
}

func appendMarshal(dst []byte, v map[string]any) ([]byte, error) {
	p, err := json.Marshal(v)
	return append(dst, p...), err
}

// plainKey: a key json.Marshal writes as is, with no escaping.
func plainKey(k string) bool {
	for i := 0; i < len(k); i++ {
		switch c := k[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '.', c == '-':
		default:
			return false
		}
	}
	return true
}

// appendJSONFloat formats f as encoding/json does for float64.
func appendJSONFloat(b []byte, f float64) []byte {
	format := byte('f')
	if a := math.Abs(f); a != 0 && (a < 1e-6 || a >= 1e21) {
		format = 'e'
	}
	b = strconv.AppendFloat(b, f, format, -1, 64)
	if format == 'e' {
		// e-09 becomes e-9, as encoding/json writes it.
		if n := len(b); n >= 4 && b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
			b[n-2] = b[n-1]
			b = b[:n-1]
		}
	}
	return b
}

func (e *enc) byte(v byte) { e.b = append(e.b, v) }
func (e *enc) uint(v int)  { e.b = binary.AppendUvarint(e.b, uint64(v)) }
func (e *enc) int(v int64) { e.b = binary.AppendVarint(e.b, v) }
func (e *enc) float(v float64) {
	e.b = binary.LittleEndian.AppendUint64(e.b, math.Float64bits(v))
}
func (e *enc) str(s string) {
	i, ok := e.idx[s]
	if !ok {
		i = len(e.strs)
		e.idx[s] = i
		e.strs = append(e.strs, s)
	}
	e.uint(i)
}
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
	b    []byte
	tab  [][]byte
	strs []string // made from tab on first use
	bad  bool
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

func (d *dec) ref() int {
	i := d.uint()
	if i >= uint64(len(d.tab)) {
		d.fail()
		return -1
	}
	return int(i)
}

func (d *dec) str() string {
	i := d.ref()
	if i < 0 {
		return ""
	}
	if d.strs[i] == "" && len(d.tab[i]) > 0 {
		d.strs[i] = string(d.tab[i])
	}
	return d.strs[i]
}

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
