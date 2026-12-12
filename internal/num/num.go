package num

import (
	"math"
	"strconv"
	"unsafe"
)

// ParseInt parses -?[0-9]{1,18}. Capping at 18 digits makes int64 overflow impossible.
func ParseInt(b []byte) (int64, bool) {
	neg := false
	if len(b) > 0 && b[0] == '-' {
		neg = true
		b = b[1:]
	}
	if len(b) == 0 || len(b) > 18 {
		return 0, false
	}
	var n int64
	for _, c := range b {
		d := c - '0'
		if d > 9 {
			return 0, false
		}
		n = n*10 + int64(d)
	}
	if neg {
		n = -n
	}
	return n, true
}

var pow10 = [...]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
	1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22}

// ParseFloat matches strconv.ParseFloat(s, 64) bit for bit. The fast path handles
// -?digits[.digits] when m <= 2^53 and frac digits <= 22: m and 10^k are then exact
// float64s, and IEEE division rounds the quotient correctly.
func ParseFloat(b []byte) (float64, bool) {
	i := 0
	neg := false
	if len(b) > 0 && b[0] == '-' {
		neg = true
		i = 1
	}
	var m uint64
	start := i
	for i < len(b) && b[i]-'0' <= 9 {
		m = m*10 + uint64(b[i]-'0')
		i++
	}
	intDigits := i - start
	frac := 0
	if intDigits > 0 && i < len(b) && b[i] == '.' {
		i++
		fs := i
		for i < len(b) && b[i]-'0' <= 9 {
			m = m*10 + uint64(b[i]-'0')
			i++
		}
		frac = i - fs
		if frac == 0 {
			return slow(b)
		}
	}
	if intDigits == 0 || i != len(b) || intDigits+frac > 19 || m > 1<<53 || frac > 22 {
		return slow(b)
	}
	f := float64(m)
	if frac > 0 {
		f /= pow10[frac]
	}
	if neg {
		f = -f
	}
	return f, true
}

func slow(b []byte) (float64, bool) {
	f, err := strconv.ParseFloat(unsafe.String(unsafe.SliceData(b), len(b)), 64)
	// NaN and Inf are not prices: one would poison candles and indicators.
	return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
}
