package loadtest

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestRunModes(t *testing.T) {
	for _, mode := range []string{"direct", "sync", "ws"} {
		t.Run(mode, func(t *testing.T) {
			var out bytes.Buffer
			cfg := Config{
				Users: 5, Rules: 200, Symbols: 50, IndShare: 0.4, Rate: 2000, Duration: 1500 * time.Millisecond,
				Batch: 10, Mode: mode, Shards: 4, Storm: 20, StormEvery: 200 * time.Millisecond, Churn: 10,
				Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			if err := Run(context.Background(), cfg, &out); err != nil {
				t.Fatal(err)
			}
			report := out.String()
			for _, want := range []string{"ticks/s", "alert latency", "storm latency", "engine:"} {
				if !strings.Contains(report, want) {
					t.Fatalf("report lacks %q:\n%s", want, report)
				}
			}
			if strings.Contains(report, "storm 0)") {
				t.Fatalf("storm rules never fired:\n%s", report)
			}
		})
	}
}
