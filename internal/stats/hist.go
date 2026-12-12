package stats

import (
	"math/bits"
	"sync/atomic"
)

const subBits = 3

// Hist is a lock-free log-linear histogram of non-negative int64 values (nanoseconds).
// Relative error is bounded by 1/2^subBits.
type Hist struct {
	b     [64 << subBits]atomic.Uint64
	count atomic.Uint64
	sum   atomic.Uint64
	max   atomic.Int64
}

func bucket(v int64) int {
	if v < 1<<subBits {
		return int(v)
	}
	u := uint64(v)
	e := bits.Len64(u) - 1 - subBits
	return (e+1)<<subBits | int(u>>uint(e))&(1<<subBits-1)
}

func lower(i int) int64 {
	if i < 1<<subBits {
		return int64(i)
	}
	e := i>>subBits - 1
	m := int64(i&(1<<subBits-1) | 1<<subBits)
	return m << uint(e)
}

func (h *Hist) Record(v int64) {
	if v < 0 {
		v = 0
	}
	h.b[bucket(v)].Add(1)
	h.count.Add(1)
	h.sum.Add(uint64(v))
	for {
		m := h.max.Load()
		if v <= m || h.max.CompareAndSwap(m, v) {
			return
		}
	}
}

type Summary struct {
	Count uint64  `json:"count"`
	Mean  float64 `json:"mean"`
	P50   int64   `json:"p50"`
	P90   int64   `json:"p90"`
	P99   int64   `json:"p99"`
	P999  int64   `json:"p999"`
	Max   int64   `json:"max"`
}

func (h *Hist) Summary() Summary {
	var counts [len(Hist{}.b)]uint64
	var total uint64
	for i := range h.b {
		counts[i] = h.b[i].Load()
		total += counts[i]
	}
	s := Summary{Count: total, Max: h.max.Load()}
	if total == 0 {
		return s
	}
	s.Mean = float64(h.sum.Load()) / float64(h.count.Load())
	q := func(f float64) int64 {
		target := uint64(f * float64(total))
		var acc uint64
		for i, c := range counts {
			acc += c
			if acc > target {
				return lower(i)
			}
		}
		return s.Max
	}
	s.P50, s.P90, s.P99, s.P999 = q(.5), q(.9), q(.99), q(.999)
	return s
}
