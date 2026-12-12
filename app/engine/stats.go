package engine

import (
	"context"
	"sync/atomic"
	"time"

	"events/internal/stats"
)

// Stats are cumulative counters since the engine started.
type Stats struct {
	Ticks     int64
	Alerts    int64
	Commits   int64
	StateRows int64
	Commit    stats.Summary
	// Latency is from tick receipt to its alert being committed, on the monotonic clock.
	Latency stats.Summary
}

type counters struct {
	ticks     atomic.Int64
	alerts    atomic.Int64
	commits   atomic.Int64
	stateRows atomic.Int64
	commit    stats.Hist
	latency   stats.Hist
}

func (e *Engine) Stats() Stats {
	return Stats{
		Ticks: e.stats.ticks.Load(), Alerts: e.stats.alerts.Load(), Commits: e.stats.commits.Load(),
		StateRows: e.stats.stateRows.Load(), Commit: e.stats.commit.Summary(),
		Latency: e.stats.latency.Summary(),
	}
}

// LogStats logs throughput and alert latency every interval until ctx is done.
func (e *Engine) LogStats(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var prev Stats
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s := e.Stats()
		if s.Ticks == prev.Ticks && s.Commits == prev.Commits {
			continue
		}
		e.log.Info("engine stats",
			"ticks", s.Ticks-prev.Ticks, "alerts", s.Alerts-prev.Alerts, "commits", s.Commits-prev.Commits,
			"latency_p50", time.Duration(s.Latency.P50), "latency_p99", time.Duration(s.Latency.P99),
			"latency_max", time.Duration(s.Latency.Max), "commit_p99", time.Duration(s.Commit.P99))
		prev = s
	}
}
