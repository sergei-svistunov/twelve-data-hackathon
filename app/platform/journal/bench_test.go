package journal

import "testing"

// BenchmarkAppend measures one durable append of a typical commit record;
// the time is dominated by the sync. Run it on the disk that matters.
func BenchmarkAppend(b *testing.B) {
	for _, bc := range benchOptions {
		b.Run(bc.name, func(b *testing.B) {
			j, err := Open(b.TempDir(), bc.opts, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = j.Close() }()
			rec := [][]byte{make([]byte, 512)}
			for i := range rec[0] {
				rec[0][i] = byte(i) | 1
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := j.Append(rec); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
