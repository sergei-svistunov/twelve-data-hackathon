// Package store keeps alerts and the engine state that must be durable with
// them. A Batch is the unit of atomicity: an alert and the edge state that
// produced it become durable together or not at all.
package store

import (
	"context"
	"time"

	"events/app/alert"
	"events/app/market"
	"events/app/rule"
)

// RuleState is the edge state of one (rule, symbol); stream and daily rules share it.
type RuleState struct {
	RuleID, Symbol string
	State          rule.State
}

// SymbolTS is the timestamp of the latest EVAL: tick, so tick order survives a restart.
type SymbolTS struct {
	Symbol string
	LastTS int64
}

// CandleRow is upserted by (Symbol, Interval, C.TS).
type CandleRow struct {
	Symbol, Interval string
	C                market.Candle
}

// Prune deletes the candles of (Symbol, Interval) that open at or before Before.
type Prune struct {
	Symbol, Interval string
	Before           int64
}

// DailyState is the last daily candle evaluated for one (rule, symbol).
type DailyState struct {
	RuleID, Symbol, LastDate string
}

// NewsState is the ids of the news items one (rule, symbol) has evaluated.
type NewsState struct {
	RuleID, Symbol string
	Seen           []string
}

// Batch is committed atomically. A Store copies what it needs before Commit
// returns, so callers may reuse every slice afterwards.
type Batch struct {
	Alerts     []alert.Alert
	RuleStates []RuleState
	Symbols    []SymbolTS
	Candles    []CandleRow
	Prunes     []Prune
	Daily      []DailyState
	News       []NewsState
	// DeleteRules drops the rule, daily and news state of these rules.
	DeleteRules []string
}

func (b *Batch) Empty() bool {
	return len(b.Alerts) == 0 && len(b.RuleStates) == 0 && len(b.Symbols) == 0 && len(b.Candles) == 0 &&
		len(b.Prunes) == 0 && len(b.Daily) == 0 && len(b.News) == 0 && len(b.DeleteRules) == 0
}

// State is everything Load restores at startup.
type State struct {
	RuleStates []RuleState
	Symbols    []SymbolTS
	Daily      []DailyState
	News       []NewsState
}

// Orphans returns the rules that have state but are not live: deleted while
// a commit of theirs was in flight, or before a crash.
func (s *State) Orphans(live map[string]bool) []string {
	seen := map[string]bool{}
	var out []string
	add := func(id string) {
		if !live[id] && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	for _, r := range s.RuleStates {
		add(r.RuleID)
	}
	for _, d := range s.Daily {
		add(d.RuleID)
	}
	for _, n := range s.News {
		add(n.RuleID)
	}
	return out
}

type Store interface {
	// Commit returns once the batch is durable and visible to AlertsSince and Candles.
	Commit(ctx context.Context, b *Batch) error
	Load(ctx context.Context) (*State, error)
	// Candles returns the newest n candles of (symbol, interval), oldest first.
	Candles(ctx context.Context, symbol, interval string, n int) ([]market.Candle, error)
	// AlertsSince returns the user's alerts detected at or after since, ordered by
	// detection time and then commit order.
	AlertsSince(ctx context.Context, user string, since time.Time) ([]alert.Alert, error)
	Close() error
}
