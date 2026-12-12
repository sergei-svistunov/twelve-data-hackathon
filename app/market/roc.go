package market

// roc is the percentage change against the close n candles ago.
type roc struct{ r ring }

func newROC(p Params) (Calculator, error) {
	n, err := p.period("time_period", 9)
	if err != nil {
		return nil, err
	}
	return &roc{r: newRing(n + 1)}, nil
}

func (c *roc) Push(v float64) { c.r.push(v) }

func (c *roc) Value(string) (float64, bool) {
	if !c.r.full() {
		return 0, false
	}
	old := c.r.back(len(c.r.buf) - 1)
	if old == 0 {
		return 0, false
	}
	return (c.r.back(0) - old) / old * 100, true
}
