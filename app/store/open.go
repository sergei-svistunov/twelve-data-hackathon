package store

import (
	"context"
	"fmt"

	"events/app/platform/journal"
	"events/app/platform/sqlite"
)

// Kind names a Store implementation.
type Kind string

const (
	KindSQLite  Kind = "sqlite"
	KindJournal Kind = "journal"
)

// stateTables hold what a Store keeps; rules stay in SQLite with either.
var stateTables = []string{"alerts", "rule_state", "symbol_state", "candles", "daily_state", "news_state"}

// Open returns the Store of kind. Switching kinds is one-way and needs an
// empty start: the other store's alerts and state would otherwise be lost
// silently, so Open refuses while the other one holds data.
func Open(ctx context.Context, kind Kind, db *sqlite.DB, opts JournalOptions) (Store, error) {
	switch kind {
	case KindSQLite:
		empty, err := journal.Empty(opts.Dir)
		if err != nil {
			return nil, err
		}
		if !empty {
			return nil, fmt.Errorf("store: %s holds a journal; start with --store journal, or remove it to switch to sqlite", opts.Dir)
		}
		return NewSQLite(db), nil
	case KindJournal:
		for _, table := range stateTables {
			var n int
			if err := db.R.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+table+")").Scan(&n); err != nil {
				return nil, err
			}
			if n != 0 {
				return nil, fmt.Errorf("store: the SQLite database has %s rows; start with --store sqlite, or clear them to switch to the journal", table)
			}
		}
		return OpenJournal(opts)
	}
	return nil, fmt.Errorf("store: unknown kind %q (sqlite or journal)", kind)
}
