package market

import (
	"errors"
	"math"
)

// bbands is a simple moving average with bands at sd population standard deviations.
type bbands struct {
	r  ring
	sd float64
}

func newBBands(p Params) (Calculator, error) {
	n, err := p.period("time_period", 20)
	if err != nil {
		return nil, err
	}
	sd, ok := p["sd"]
	if !ok {
		sd = 2
	}
	if sd <= 0 || math.IsNaN(sd) || math.IsInf(sd, 0) {
		return nil, errors.New("sd: must be a positive number")
	}
	return &bbands{r: newRing(n), sd: sd}, nil
}

func (b *bbands) Push(c float64) { b.r.push(c) }

func (b *bbands) Value(output string) (float64, bool) {
	if !b.r.full() {
		return 0, false
	}
	n := float64(len(b.r.buf))
	mean := b.r.sum() / n
	var ss float64
	for _, v := range b.r.buf {
		d := v - mean
		ss += d * d
	}
	dev := b.sd * math.Sqrt(ss/n)
	switch output {
	case "upper_band":
		return mean + dev, true
	case "lower_band":
		return mean - dev, true
	}
	return mean, true
}
