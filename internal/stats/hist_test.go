package stats

import "testing"

func TestBucketMonotonicAndBounded(t *testing.T) {
	prev := -1
	for v := int64(0); v < 1<<40; v = v*9/8 + 1 {
		i := bucket(v)
		if i < prev {
			t.Fatalf("non-monotonic at %d", v)
		}
		prev = i
		lo := lower(i)
		if lo > v || float64(v-lo) > float64(v)/(1<<subBits)+1 {
			t.Fatalf("v=%d bucket=%d lower=%d", v, i, lo)
		}
	}
}

func TestSummary(t *testing.T) {
	var h Hist
	for i := int64(1); i <= 1000; i++ {
		h.Record(i * 1000)
	}
	s := h.Summary()
	if s.Count != 1000 || s.Max != 1000000 {
		t.Fatalf("%+v", s)
	}
	if s.P50 < 450000 || s.P50 > 510000 || s.P99 < 900000 {
		t.Fatalf("%+v", s)
	}
}

func BenchmarkRecord(b *testing.B) {
	var h Hist
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		h.Record(int64(i))
	}
}
