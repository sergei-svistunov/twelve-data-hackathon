package feed

import (
	"bytes"
	"strconv"
	"unsafe"
)

var (
	keySymbol = []byte(`"symbol"`)
	keyPrice  = []byte(`"price"`)
	keyTS     = []byte(`"timestamp"`)
	keyEvent  = []byte(`"event"`)
	evPrice   = []byte(`price`)
)

// Price is the parsed form of a price event. Sym aliases the input buffer.
type Price struct {
	Sym   []byte
	Price float64
	TS    int64
}

// ParsePrice extracts fields from a flat JSON price event without allocating.
func ParsePrice(msg []byte, out *Price) bool {
	if ev, ok := field(msg, keyEvent); ok && !bytes.Equal(unquote(ev), evPrice) {
		return false
	}
	sym, ok := field(msg, keySymbol)
	if !ok {
		return false
	}
	out.Sym = unquote(sym)
	p, ok := field(msg, keyPrice)
	if !ok {
		return false
	}
	f, err := strconv.ParseFloat(b2s(unquote(p)), 64)
	if err != nil {
		return false
	}
	out.Price = f
	out.TS = 0
	if ts, ok := field(msg, keyTS); ok {
		out.TS, _ = strconv.ParseInt(b2s(unquote(ts)), 10, 64)
	}
	return true
}

// field returns the raw value bytes for key: a quoted string including quotes, or a bare token.
func field(msg, key []byte) ([]byte, bool) {
	off := 0
	for {
		k := bytes.Index(msg[off:], key)
		if k < 0 {
			return nil, false
		}
		i := off + k + len(key)
		for i < len(msg) && isSpace(msg[i]) {
			i++
		}
		if i < len(msg) && msg[i] == ':' {
			i++
			for i < len(msg) && isSpace(msg[i]) {
				i++
			}
			return value(msg, i)
		}
		off = i
	}
}

func value(msg []byte, i int) ([]byte, bool) {
	if i >= len(msg) {
		return nil, false
	}
	if msg[i] == '"' {
		j := bytes.IndexByte(msg[i+1:], '"')
		if j < 0 {
			return nil, false
		}
		return msg[i : i+j+2], true
	}
	j := i
	for j < len(msg) && msg[j] != ',' && msg[j] != '}' && msg[j] != ']' && !isSpace(msg[j]) {
		j++
	}
	return msg[i:j], j > i
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

func unquote(b []byte) []byte {
	if len(b) >= 2 && b[0] == '"' {
		return b[1 : len(b)-1]
	}
	return b
}

// b2s is safe here because strconv does not retain its argument on success.
func b2s(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }
