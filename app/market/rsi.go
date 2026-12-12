package market

// rsi uses Wilder smoothing seeded with the simple average of the first n
// gains and losses, so it needs n+1 closes.
type rsi struct {
	n                int
	prev             float64
	hasPrev          bool
	changes          int
	gainSum, lossSum float64
	avgGain, avgLoss float64
}

func newRSI(p Params) (Calculator, error) {
	n, err := p.period("time_period", 14)
	if err != nil {
		return nil, err
	}
	return &rsi{n: n}, nil
}

func (r *rsi) Push(c float64) {
	if !r.hasPrev {
		r.prev, r.hasPrev = c, true
		return
	}
	d := c - r.prev
	r.prev = c
	gain, loss := 0.0, 0.0
	if d > 0 {
		gain = d
	} else {
		loss = -d
	}
	if r.changes < r.n {
		r.gainSum += gain
		r.lossSum += loss
		r.changes++
		if r.changes == r.n {
			r.avgGain, r.avgLoss = r.gainSum/float64(r.n), r.lossSum/float64(r.n)
		}
		return
	}
	k := float64(r.n)
	r.avgGain = (r.avgGain*(k-1) + gain) / k
	r.avgLoss = (r.avgLoss*(k-1) + loss) / k
}

func (r *rsi) Value(string) (float64, bool) {
	if r.changes < r.n {
		return 0, false
	}
	if t := r.avgGain + r.avgLoss; t != 0 {
		return 100 * r.avgGain / t, true
	}
	return 0, true
}
