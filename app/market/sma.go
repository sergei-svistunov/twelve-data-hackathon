package market

type sma struct {
	r   ring
	sum float64
}

func newSMA(p Params) (Calculator, error) {
	n, err := p.period("time_period", 9)
	if err != nil {
		return nil, err
	}
	return &sma{r: newRing(n)}, nil
}

func (s *sma) Push(c float64) {
	if s.r.full() {
		s.sum += c - s.r.push(c)
		if s.r.i == 0 {
			s.sum = s.r.sum() // bound the rounding drift of the running sum
		}
		return
	}
	s.r.push(c)
	s.sum += c
}

func (s *sma) Value(string) (float64, bool) {
	if !s.r.full() {
		return 0, false
	}
	return s.sum / float64(len(s.r.buf)), true
}
