package market

// ema is the standard exponential average with alpha = 2/(n+1), seeded with
// the simple average of the first n closes.
type ema struct {
	n     int
	alpha float64
	count int
	sum   float64
	val   float64
}

func newEMA(p Params) (Calculator, error) {
	n, err := p.period("time_period", 9)
	if err != nil {
		return nil, err
	}
	return newEMAn(n), nil
}

func newEMAn(n int) *ema { return &ema{n: n, alpha: 2 / float64(n+1)} }

func (e *ema) Push(c float64) {
	if e.count < e.n {
		e.sum += c
		e.count++
		if e.count == e.n {
			e.val = e.sum / float64(e.n)
		}
		return
	}
	e.val += e.alpha * (c - e.val)
}

func (e *ema) ready() bool { return e.count >= e.n }

func (e *ema) Value(string) (float64, bool) { return e.val, e.ready() }
