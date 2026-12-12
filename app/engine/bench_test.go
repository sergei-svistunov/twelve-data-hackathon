package engine

import (
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"events/app/platform/sqlite"
	"events/app/rule"
	"events/app/store"
)

func benchShard(b *testing.B, ruleJSON string) (*shard, []Tick) {
	b.Helper()
	db, err := sqlite.Open(filepath.Join(b.TempDir(), "e.db"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	e := New(store.NewSQLite(db), slog.New(slog.NewTextHandler(io.Discard, nil)), 1)
	r, err := rule.Parse([]byte(ruleJSON))
	if err != nil {
		b.Fatal(err)
	}
	r.ID = "r1"
	s := e.shards[0]
	go e.committer()
	b.Cleanup(func() { close(e.commits) })
	s.handle(&addSlot{user: "u1", rule: r, symbol: "EVAL:A", state: r.NewState()})
	ticks := make([]Tick, 4096)
	for i := range ticks {
		ticks[i] = Tick{Symbol: "EVAL:A", Price: 100 + float64(i%17), TS: time.Unix(baseTS+int64(i), 0).UTC()}
	}
	return s, ticks
}

// BenchmarkTickPath measures a batch of 4096 one-second-apart ticks through one
// rule; with a 1min indicator one tick in sixty closes a candle. The SQLite
// flush after each batch is outside the timed region.
func BenchmarkTickPath(b *testing.B) {
	for _, tc := range []struct{ name, rule string }{
		{"price", `{"symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"lt","right":{"value":0}}}`},
		{"rsi1min", `{"symbols":["EVAL:A"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1min"}},"op":"lt","right":{"value":-1}}}`},
		{"macd1min", `{"symbols":["EVAL:A"],"condition":{"left":{"indicator":{"name":"macd","interval":"1min","output":"macd_hist"}},"op":"lt","right":{"value":-1000}}}`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			s, ticks := benchShard(b, tc.rule)
			span := time.Duration(len(ticks)) * time.Second
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s.ticks(ticks)
				b.StopTimer()
				s.commit()
				for j := range ticks {
					ticks[j].TS = ticks[j].TS.Add(span)
				}
				b.StartTimer()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(ticks)), "ns/tick")
		})
	}
}

// BenchmarkAlertFor measures building an alert and the JSON of its values the
// store writes.
func BenchmarkAlertFor(b *testing.B) {
	r := &rule.Rule{ID: "r1"}
	sl := &slot{user: "u1", rule: r, symbol: "EVAL:A"}
	t := Tick{Symbol: "EVAL:A", Price: 101.25, TS: time.Unix(baseTS, 0).UTC()}
	var s shard
	b.ReportAllocs()
	for b.Loop() {
		a := s.alertFor(sl, &t)
		if _, err := a.ValuesJSON(); err != nil {
			b.Fatal(err)
		}
	}
}
