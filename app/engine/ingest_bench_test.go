package engine

import (
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"events/app/platform/sqlite"
	"events/app/rule"
	"events/app/store"
)

// BenchmarkIngest measures the feed path end to end through the public API:
// ticks for 1000 symbols, each watched by 20 price rules (crossing and
// threshold levels around the price), in batches of 1 (WebSocket messages) or
// 64 ticks, until every shard has processed them. Alerts are rare: levels sit
// away from the oscillating price except one crossing per symbol.
func BenchmarkIngest(b *testing.B) {
	for _, batch := range []int{1, 64} {
		b.Run(fmt.Sprintf("batch%d", batch), func(b *testing.B) {
			db, err := sqlite.Open(filepath.Join(b.TempDir(), "e.db"))
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = db.Close() })
			e := New(store.NewSQLite(db), slog.New(slog.NewTextHandler(io.Discard, nil)), 8)
			e.Start()
			b.Cleanup(e.Stop)
			const nsym = 1000
			syms := make([]string, nsym)
			for i := range syms {
				syms[i] = fmt.Sprintf("S%d", i)
			}
			ops := []string{"crosses_above", "crosses_below", "gt", "lt"}
			for k := range 20 {
				body := fmt.Sprintf(`{"symbols":["%s"],"condition":{"left":{"price":{}},"op":%q,"right":{"value":%d}}}`,
					joinSyms(syms), ops[k%4], 50+k*10)
				r, err := rule.Parse([]byte(body))
				if err != nil {
					b.Fatal(err)
				}
				r.ID = fmt.Sprintf("r%d", k)
				e.AddRule("u1", r, nil)
			}
			e.Sync()
			ts := time.Unix(baseTS, 0).UTC()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i += batch {
				ticks := make([]Tick, batch)
				for k := range ticks {
					n := i + k
					ticks[k] = Tick{Symbol: syms[n%nsym], Price: 150 + float64(n%7), TS: ts.Add(time.Duration(n) * time.Millisecond)}
				}
				if err := e.Ingest(ticks, false); err != nil {
					b.Fatal(err)
				}
			}
			e.Sync()
		})
	}
}

func joinSyms(s []string) string {
	out := ""
	for i, x := range s {
		if i > 0 {
			out += `","`
		}
		out += x
	}
	return out
}
