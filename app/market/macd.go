package market

import "errors"

// macd follows TA-Lib: both EMAs first exist at close number `slow`, the fast
// one seeded with the average of the last `fast` closes at that point; the
// signal line is an EMA of the macd line seeded with its first `signal` values.
type macd struct {
	fast, slow       int
	count            int
	recent           ring
	slowSum          float64
	fastEMA, slowEMA *ema
	sig              *ema
	line             float64
}

func newMACD(p Params) (Calculator, error) {
	fast, err := p.period("fast_period", 12)
	if err != nil {
		return nil, err
	}
	slow, err := p.period("slow_period", 26)
	if err != nil {
		return nil, err
	}
	signal, err := p.period("signal_period", 9)
	if err != nil {
		return nil, err
	}
	if fast >= slow {
		return nil, errors.New("fast_period: must be smaller than slow_period")
	}
	return &macd{
		fast: fast, slow: slow, recent: newRing(fast),
		fastEMA: newEMAn(fast), slowEMA: newEMAn(slow), sig: newEMAn(signal),
	}, nil
}

func macdSpan(p Params) int {
	slow, _ := p.period("slow_period", 26)
	signal, _ := p.period("signal_period", 9)
	return slow + signal
}

func (m *macd) Push(c float64) {
	m.count++
	switch {
	case m.count < m.slow:
		m.recent.push(c)
		m.slowSum += c
		return
	case m.count == m.slow:
		m.recent.push(c)
		m.slowSum += c
		m.slowEMA.val, m.slowEMA.count = m.slowSum/float64(m.slow), m.slow
		m.fastEMA.val, m.fastEMA.count = m.recent.sum()/float64(m.fast), m.fast
	default:
		m.slowEMA.Push(c)
		m.fastEMA.Push(c)
	}
	m.line = m.fastEMA.val - m.slowEMA.val
	m.sig.Push(m.line)
}

// Value: like TA-Lib, all three lines first exist together, once the signal
// line has its slow+signal-1 closes; before that the indicator has not
// enough candles and comparisons with it are false.
func (m *macd) Value(output string) (float64, bool) {
	if m.count < m.slow || !m.sig.ready() {
		return 0, false
	}
	switch output {
	case "macd_signal":
		return m.sig.val, true
	case "macd_hist":
		return m.line - m.sig.val, true
	}
	return m.line, true
}
