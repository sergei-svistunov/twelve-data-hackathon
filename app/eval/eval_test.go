package eval

import (
	"bytes"
	"strings"
	"testing"
)

func TestDecode(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		n          int
		bad        string
	}{
		{"one tick", `{"ticks":[{"symbol":"EVAL:A","price":1.5,"timestamp":"2026-12-12T00:00:00Z"}]}`, 1, ""},
		{"empty array", `{"ticks":[]}`, 0, ""},
		{"missing ticks", `{}`, 0, "ticks: required array"},
		{"null ticks", `{"ticks":null}`, 0, "ticks: required array"},
		{"wrong type", `{"ticks":[{"symbol":1}]}`, 0, "must be"},
		{"not json", `{"ticks":`, 0, "invalid JSON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r request
			// A reused request must not leak ticks from the previous one.
			if _, bad := r.decode(strings.NewReader(`{"ticks":[{"symbol":"X"},{"symbol":"Y"}]}`)); bad != "" {
				t.Fatal(bad)
			}
			ticks, bad := r.decode(strings.NewReader(tc.body))
			if tc.bad != "" {
				if !strings.Contains(bad, tc.bad) {
					t.Fatalf("error %q, want it to contain %q", bad, tc.bad)
				}
				return
			}
			if bad != "" || len(ticks) != tc.n {
				t.Fatalf("got %d ticks, error %q", len(ticks), bad)
			}
		})
	}
}

func TestDecodeTooLarge(t *testing.T) {
	var r request
	body := `{"ticks":[` + strings.Repeat(" ", maxBody) + `]}`
	if _, bad := r.decode(strings.NewReader(body)); !strings.Contains(bad, "larger than") {
		t.Fatalf("error %q", bad)
	}
}

func BenchmarkDecode(b *testing.B) {
	for _, n := range []int{1, 100} {
		var buf bytes.Buffer
		buf.WriteString(`{"ticks":[`)
		for i := range n {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.WriteString(`{"symbol":"EVAL:A","price":101.25,"timestamp":"2026-12-12T00:00:00Z"}`)
		}
		buf.WriteString(`]}`)
		body := buf.Bytes()
		b.Run(map[int]string{1: "ticks=1", 100: "ticks=100"}[n], func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				r := requests.Get().(*request)
				if _, bad := r.decode(bytes.NewReader(body)); bad != "" {
					b.Fatal(bad)
				}
				requests.Put(r)
			}
		})
	}
}
