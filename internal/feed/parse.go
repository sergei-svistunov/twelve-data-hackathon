package feed

import (
	"bytes"
	"unsafe"

	"events/internal/num"
)

// Price is the parsed form of a price event. Sym aliases the input buffer.
type Price struct {
	Sym   []byte
	Price float64
	TS    int64
}

const (
	hasEvent = 1 << iota
	hasSym
	hasPrice
	hasTS
	hasAll = hasEvent | hasSym | hasPrice | hasTS
)

// ParsePrice reads the top-level keys of a JSON price event in one pass without allocating.
// It stops as soon as event, symbol, price and timestamp have all been seen.
func ParsePrice(msg []byte, out *Price) bool {
	i := skipSpace(msg, 0)
	if i >= len(msg) || msg[i] != '{' {
		return false
	}
	i++
	var seen int
	var sym, price []byte
	var ts int64
	for seen != hasAll {
		i = skipSpace(msg, i)
		if i >= len(msg) {
			return false
		}
		if msg[i] == '}' {
			break
		}
		if msg[i] != '"' {
			return false
		}
		end := strEnd(msg, i+1)
		if end < 0 {
			return false
		}
		key := msg[i+1 : end]
		i = skipSpace(msg, end+1)
		if i >= len(msg) || msg[i] != ':' {
			return false
		}
		i = skipSpace(msg, i+1)
		vs := i
		i = skipValue(msg, i)
		if i < 0 {
			return false
		}
		v := unquote(msg[vs:i])
		switch unsafe.String(unsafe.SliceData(key), len(key)) {
		case "event":
			if unsafe.String(unsafe.SliceData(v), len(v)) != "price" {
				return false
			}
			seen |= hasEvent
		case "symbol":
			sym = v
			seen |= hasSym
		case "price":
			price = v
			seen |= hasPrice
		case "timestamp":
			ts, _ = num.ParseInt(v)
			seen |= hasTS
		}
		i = skipSpace(msg, i)
		if i < len(msg) && msg[i] == ',' {
			i++
		}
	}
	if seen&(hasSym|hasPrice) != hasSym|hasPrice {
		return false
	}
	f, ok := num.ParseFloat(price)
	if !ok {
		return false
	}
	out.Sym = sym
	out.Price = f
	out.TS = ts
	return true
}

func skipSpace(msg []byte, i int) int {
	for i < len(msg) && isSpace(msg[i]) {
		i++
	}
	return i
}

// strEnd returns the index of the quote closing a string whose body starts at i, or -1.
func strEnd(msg []byte, i int) int {
	for {
		j := bytes.IndexByte(msg[i:], '"')
		if j < 0 {
			return -1
		}
		j += i
		bs := 0
		for k := j - 1; k >= i && msg[k] == '\\'; k-- {
			bs++
		}
		if bs&1 == 0 {
			return j
		}
		i = j + 1
	}
}

// skipValue returns the index just past the JSON value starting at i, or -1 if malformed.
func skipValue(msg []byte, i int) int {
	if i >= len(msg) {
		return -1
	}
	switch msg[i] {
	case '"':
		j := strEnd(msg, i+1)
		if j < 0 {
			return -1
		}
		return j + 1
	case '{', '[':
		depth := 0
		for i < len(msg) {
			switch msg[i] {
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			case '"':
				j := strEnd(msg, i+1)
				if j < 0 {
					return -1
				}
				i = j
			}
			i++
		}
		return -1
	}
	j := i
	for j < len(msg) && msg[j] != ',' && msg[j] != '}' && msg[j] != ']' && !isSpace(msg[j]) {
		j++
	}
	if j == i {
		return -1
	}
	return j
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

func unquote(b []byte) []byte {
	if len(b) >= 2 && b[0] == '"' {
		return b[1 : len(b)-1]
	}
	return b
}
