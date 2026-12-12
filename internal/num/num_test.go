package num

import (
	"math"
	"strconv"
	"strings"
	"testing"
	"unsafe"
)

func TestParseInt(t *testing.T) {
	ok := map[string]int64{
		"0": 0, "-0": 0, "7": 7, "-12345": -12345, "007": 7,
		"1592249566000":       1592249566000,
		"999999999999999999":  999999999999999999,
		"-999999999999999999": -999999999999999999,
	}
	for s, want := range ok {
		if got, k := ParseInt([]byte(s)); !k || got != want {
			t.Errorf("ParseInt(%q) = %d, %v; want %d", s, got, k, want)
		}
	}
	for _, s := range []string{"", "-", "+5", "1.0", "12a", " 1", "--1", "1234567890123456789", "9223372036854775807"} {
		if _, k := ParseInt([]byte(s)); k {
			t.Errorf("ParseInt(%q) accepted", s)
		}
	}
}

func TestParseFloat(t *testing.T) {
	cases := []string{
		"-123.45", "0", "-0", "-0.0", "342.0", "1.08534", "67432.1250", "101234.5",
		"0.1", "0.3", "9007199254740992", "9007199254740993", "1.7976931348623157",
		"123456789012345678901234", "0.0000000000000000000001", "0.00000000000000000000001",
		".5", "5.", "+1.5", "1e5", "1.5E-3", "inf", "NaN", "0x1p-2", "1_000",
		"", "-", ".", "-.", "1.2.3", "abc", " 1", "1 ",
	}
	for _, s := range cases {
		checkFloat(t, s)
	}
}

func checkFloat(t *testing.T, s string) {
	want, err := strconv.ParseFloat(s, 64)
	got, ok := ParseFloat([]byte(s))
	finite := err == nil && !math.IsNaN(want) && !math.IsInf(want, 0)
	if ok != finite {
		t.Fatalf("ParseFloat(%q) ok=%v, strconv %v err=%v (NaN and Inf must be rejected)", s, ok, want, err)
	}
	if ok && math.Float64bits(got) != math.Float64bits(want) {
		t.Fatalf("ParseFloat(%q) = %v (%x), strconv %v (%x)", s, got, math.Float64bits(got), want, math.Float64bits(want))
	}
}

func b2s(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }

func FuzzParseFloat(f *testing.F) {
	for _, s := range []string{"-123.45", "1.08534", "67432.1250", "9007199254740993", "1e5", ".5", "0.1"} {
		f.Add(s)
	}
	f.Fuzz(checkFloat)
}

func FuzzParseInt(f *testing.F) {
	for _, s := range []string{"-12345", "1592249566000", "+5", "-", "999999999999999999"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got, ok := ParseInt([]byte(s))
		want, err := strconv.ParseInt(s, 10, 64)
		if ok {
			if err != nil || got != want {
				t.Fatalf("ParseInt(%q) = %d, strconv %d %v", s, got, want, err)
			}
			return
		}
		digits := strings.TrimPrefix(s, "-")
		if err == nil && !strings.HasPrefix(s, "+") && len(digits) <= 18 {
			t.Fatalf("ParseInt(%q) rejected, strconv = %d", s, want)
		}
	})
}

var (
	intInputs   = []string{"-12345", "1592249566000"}
	floatInputs = []string{"-123.45", "1.08534", "67432.1250"}
	sinkI       int64
	sinkF       float64
)

func BenchmarkParseInt(b *testing.B) {
	for _, s := range intInputs {
		in := []byte(s)
		b.Run(s+"/num", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkI, _ = ParseInt(in)
			}
		})
		b.Run(s+"/strconv", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkI, _ = strconv.ParseInt(b2s(in), 10, 64)
			}
		})
	}
}

func BenchmarkParseFloat(b *testing.B) {
	for _, s := range floatInputs {
		in := []byte(s)
		b.Run(s+"/num", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkF, _ = ParseFloat(in)
			}
		})
		b.Run(s+"/strconv", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkF, _ = strconv.ParseFloat(b2s(in), 64)
			}
		})
	}
}
