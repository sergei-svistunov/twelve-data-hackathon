package cmd

import (
	"net/http"
	"time"

	"github.com/spf13/cobra"

	"events/app/loadtest"
)

func loadtestCmd() *cobra.Command {
	var c loadtest.Config
	var pprofAddr string
	cmd := &cobra.Command{
		Use:   "loadtest",
		Short: "Drive the engine in-process with many users, rules and a tick flood",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if pprofAddr != "" {
				go func() { _ = http.ListenAndServe(pprofAddr, nil) }()
			}
			return loadtest.Run(cmd.Context(), c, cmd.OutOrStdout())
		},
	}
	f := cmd.Flags()
	f.IntVar(&c.Users, "users", 500, "users owning the rules")
	f.IntVar(&c.Rules, "rules", 20000, "random rules")
	f.IntVar(&c.Symbols, "symbols", 5000, "symbols")
	f.Float64Var(&c.IndShare, "indicators", 0.4, "share of rules using indicators")
	f.IntVar(&c.Rate, "rate", 20000, "ticks per second (0: as fast as possible)")
	f.DurationVar(&c.Duration, "duration", 30*time.Second, "how long to send ticks")
	f.IntVar(&c.Batch, "batch", 1, "ticks per Ingest call (direct and sync modes)")
	f.StringVar(&c.Mode, "mode", "direct", "direct (Ingest like the feed), sync (wait for commit like /eval/ticks) or ws (simulated WebSocket feed)")
	f.IntVar(&c.Shards, "shards", 0, "engine shards (0: one per CPU)")
	f.StringVar(&c.DB, "db", "", "SQLite file (default: a temporary one)")
	f.IntVar(&c.Storm, "storm", 0, "rules on one symbol that all fire on the same tick")
	f.DurationVar(&c.StormEvery, "storm-every", time.Second, "interval between storm ticks")
	f.IntVar(&c.Churn, "churn", 0, "rules replaced per second")
	f.StringVar(&pprofAddr, "pprof", "", "serve net/http/pprof on this address while the test runs")
	return cmd
}
