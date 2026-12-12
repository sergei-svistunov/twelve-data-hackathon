// Package sqlite opens the engine database: one writer connection (SQLite
// serializes writers anyway) and a read pool, WAL with full fsync so a
// committed alert survives kill -9.
package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"time"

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
	// ckpt checkpoints the WAL off the writer: an auto-checkpoint runs inside
	// a commit and held the writer for 50-250 ms.
	ckpt *sql.DB
	stop chan struct{}
	done chan struct{}
}

const checkpointEvery = 500 * time.Millisecond

func Open(path string) (*DB, error) {
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous(FULL)")
	q.Add("_pragma", "busy_timeout(5000)")
	dsn := "file:" + path + "?" + q.Encode()
	// Auto-checkpoint stays as a backstop if the checkpointer falls behind.
	q.Add("_pragma", "wal_autocheckpoint(16384)")
	q.Add("_pragma", "cache_size(-65536)")
	w, err := sql.Open("sqlite", "file:"+path+"?"+q.Encode())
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
	c, err := sql.Open("sqlite", dsn)
	if err != nil {
		_ = w.Close()
		_ = r.Close()
		return nil, err
	}
	c.SetMaxOpenConns(1)
	d := &DB{W: w, R: r, ckpt: c, stop: make(chan struct{}), done: make(chan struct{})}
	if _, err := w.Exec(schema); err != nil {
		close(d.done)
		_ = d.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	go d.checkpoint()
	return d, nil
}

func (d *DB) checkpoint() {
	defer close(d.done)
	t := time.NewTicker(checkpointEvery)
	defer t.Stop()
	for {
		select {
		case <-d.stop:
			return
		case <-t.C:
			_, _ = d.ckpt.Exec(`PRAGMA wal_checkpoint(PASSIVE)`)
		}
	}
}

func (d *DB) Close() error {
	close(d.stop)
	<-d.done
	err := d.R.Close()
	if e := d.W.Close(); err == nil {
		err = e
	}
	if e := d.ckpt.Close(); err == nil {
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
