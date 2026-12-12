package alert

import (
	"encoding/json"
	"math"
	"testing"
)

func TestPriceValuesMatchesEncodingJSON(t *testing.T) {
	for _, p := range []float64{0, 1, -1.5, 101.25, 1e-7, 1.5e-9, 123456789.123, 1e21, 1e20, math.MaxFloat64, math.SmallestNonzeroFloat64} {
		want, err := json.Marshal(map[string]any{"price": p})
		if err != nil {
			t.Fatal(err)
		}
		if got := PriceValues(p); string(got) != string(want) {
			t.Errorf("%v: got %s, want %s", p, got, want)
		}
	}
	for _, p := range []float64{math.NaN(), math.Inf(1)} {
		if got := PriceValues(p); string(got) != `{"price":null}` || !json.Valid(got) {
			t.Errorf("%v: got %s", p, got)
		}
	}
}
