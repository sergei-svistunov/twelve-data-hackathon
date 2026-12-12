// Package sqlite opens the engine database: one writer connection (SQLite
// serializes writers anyway) and a read pool, WAL with full fsync so a
// committed alert survives kill -9.
package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"

	_ "modernc.org/sqlite"
)

// Querier is satisfied by *sql.DB and *sql.Tx so repositories work inside or outside a transaction.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type DB struct {
	W *sql.DB
	R *sql.DB
}

func Open(path string) (*DB, error) {
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous(FULL)")
	q.Add("_pragma", "busy_timeout(5000)")
	dsn := "file:" + path + "?" + q.Encode()
	w, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	w.SetMaxOpenConns(1)
	r, err := sql.Open("sqlite", dsn)
	if err != nil {
		_ = w.Close()
		return nil, err
	}
	r.SetMaxOpenConns(8)
	d := &DB{W: w, R: r}
	if _, err := w.Exec(schema); err != nil {
		_ = d.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return d, nil
}

func (d *DB) Close() error {
	err := d.R.Close()
	if e := d.W.Close(); err == nil {
		err = e
	}
	return err
}

// Tx runs fn in a write transaction on the single writer connection.
func (d *DB) Tx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := d.W.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

const schema = `
CREATE TABLE IF NOT EXISTS rules (
	seq        INTEGER PRIMARY KEY AUTOINCREMENT,
	id         TEXT NOT NULL UNIQUE,
	user_id    TEXT NOT NULL,
	name       TEXT NOT NULL,
	symbols    TEXT NOT NULL,
	condition  TEXT NOT NULL,
	created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS rules_user ON rules(user_id, seq);

CREATE TABLE IF NOT EXISTS rule_state (
	rule_id TEXT NOT NULL,
	symbol  TEXT NOT NULL,
	fired   INTEGER NOT NULL,
	prev    BLOB NOT NULL,
	PRIMARY KEY (rule_id, symbol)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS alerts (
	seq          INTEGER PRIMARY KEY AUTOINCREMENT,
	alert_id     TEXT NOT NULL UNIQUE,
	user_id      TEXT NOT NULL,
	rule_id      TEXT NOT NULL,
	symbol       TEXT NOT NULL,
	triggered_at INTEGER NOT NULL,
	detected_at  INTEGER NOT NULL,
	vals         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS alerts_user ON alerts(user_id, detected_at, seq);

CREATE TABLE IF NOT EXISTS candles (
	symbol   TEXT NOT NULL,
	interval TEXT NOT NULL,
	open_ts  INTEGER NOT NULL,
	open     REAL NOT NULL,
	high     REAL NOT NULL,
	low      REAL NOT NULL,
	close    REAL NOT NULL,
	PRIMARY KEY (symbol, interval, open_ts)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS daily_state (
	rule_id   TEXT NOT NULL,
	symbol    TEXT NOT NULL,
	last_date TEXT NOT NULL,
	PRIMARY KEY (rule_id, symbol)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS news_state (
	rule_id TEXT NOT NULL,
	symbol  TEXT NOT NULL,
	seen    TEXT NOT NULL,
	PRIMARY KEY (rule_id, symbol)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS symbol_state (
	symbol  TEXT PRIMARY KEY,
	last_ts INTEGER NOT NULL
) WITHOUT ROWID;
`
