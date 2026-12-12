package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"events/app/alert"
	"events/app/market"
	"events/app/platform/sqlite"
)

// SQLite keeps the store in the engine database. Statements are prepared once
// on the writer connection: compiling SQL per row was a third of the writer's time.
type SQLite struct {
	db *sqlite.DB

	mu    sync.Mutex
	ready atomic.Bool
	stmts [nStmts]*sql.Stmt
}

const (
	stAlert = iota
	stRuleState
	stSymbol
	stCandle
	stPrune
	stDaily
	stNews
	stDelRuleState
	stDelDaily
	stDelNews
	nStmts
)

var sqls = [nStmts]string{
	stAlert:        `INSERT INTO alerts (alert_id, user_id, rule_id, symbol, triggered_at, detected_at, vals) VALUES (?,?,?,?,?,?,?)`,
	stRuleState:    `INSERT INTO rule_state (rule_id, symbol, fired, prev) VALUES (?,?,?,?) ON CONFLICT(rule_id, symbol) DO UPDATE SET fired=excluded.fired, prev=excluded.prev`,
	stSymbol:       `INSERT INTO symbol_state (symbol, last_ts) VALUES (?,?) ON CONFLICT(symbol) DO UPDATE SET last_ts=excluded.last_ts`,
	stCandle:       `INSERT OR REPLACE INTO candles (symbol, interval, open_ts, open, high, low, close) VALUES (?,?,?,?,?,?,?)`,
	stPrune:        `DELETE FROM candles WHERE symbol=? AND interval=? AND open_ts<=?`,
	stDaily:        `INSERT INTO daily_state (rule_id, symbol, last_date) VALUES (?,?,?) ON CONFLICT(rule_id, symbol) DO UPDATE SET last_date=excluded.last_date`,
	stNews:         `INSERT INTO news_state (rule_id, symbol, seen) VALUES (?,?,?) ON CONFLICT(rule_id, symbol) DO UPDATE SET seen=excluded.seen`,
	stDelRuleState: `DELETE FROM rule_state WHERE rule_id=?`,
	stDelDaily:     `DELETE FROM daily_state WHERE rule_id=?`,
	stDelNews:      `DELETE FROM news_state WHERE rule_id=?`,
}

func NewSQLite(db *sqlite.DB) *SQLite { return &SQLite{db: db} }

// prepare compiles the statements on first use. A failure is not kept: the
// next commit tries again, so a transient error cannot fail every later one.
// The caller's context is not used, a canceled caller must not poison it.
func (s *SQLite) prepare() error {
	if s.ready.Load() {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ready.Load() {
		return nil
	}
	for i, q := range sqls {
		if s.stmts[i] != nil {
			continue
		}
		st, err := s.db.W.PrepareContext(context.Background(), q)
		if err != nil {
			return err
		}
		s.stmts[i] = st
	}
	s.ready.Store(true)
	return nil
}

func (s *SQLite) Commit(ctx context.Context, b *Batch) error {
	if b.Empty() {
		return nil
	}
	if err := s.prepare(); err != nil {
		return err
	}
	return s.db.Tx(ctx, func(tx *sql.Tx) error {
		var bound [nStmts]*sql.Stmt
		exec := func(i int, args ...any) error {
			if bound[i] == nil {
				bound[i] = tx.StmtContext(ctx, s.stmts[i])
			}
			_, err := bound[i].ExecContext(ctx, args...)
			return err
		}
		for _, id := range b.DeleteRules {
			for _, st := range [...]int{stDelRuleState, stDelDaily, stDelNews} {
				if err := exec(st, id); err != nil {
					return err
				}
			}
		}
		for i := range b.Alerts {
			a := &b.Alerts[i]
			vals, err := a.ValuesJSON()
			if err != nil {
				return err
			}
			if err := exec(stAlert, a.ID, a.UserID, a.RuleID, a.Symbol, a.TriggeredAt.UnixNano(), a.DetectedAt.UnixNano(), string(vals)); err != nil {
				return err
			}
		}
		for i := range b.RuleStates {
			r := &b.RuleStates[i]
			if err := exec(stRuleState, r.RuleID, r.Symbol, r.State.Fired, r.State.Prev); err != nil {
				return err
			}
		}
		for _, sy := range b.Symbols {
			if err := exec(stSymbol, sy.Symbol, sy.LastTS); err != nil {
				return err
			}
		}
		for _, c := range b.Candles {
			if err := exec(stCandle, c.Symbol, c.Interval, c.C.TS, c.C.Open, c.C.High, c.C.Low, c.C.Close); err != nil {
				return err
			}
		}
		for _, p := range b.Prunes {
			if err := exec(stPrune, p.Symbol, p.Interval, p.Before); err != nil {
				return err
			}
		}
		for _, d := range b.Daily {
			if err := exec(stDaily, d.RuleID, d.Symbol, d.LastDate); err != nil {
				return err
			}
		}
		for _, n := range b.News {
			seen, err := json.Marshal(n.Seen)
			if err != nil {
				return err
			}
			if err := exec(stNews, n.RuleID, n.Symbol, string(seen)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *SQLite) Load(ctx context.Context) (*State, error) {
	st := &State{}
	err := query(ctx, s.db, `SELECT rule_id, symbol, fired, prev FROM rule_state`, func(rows *sql.Rows) error {
		var r RuleState
		if err := rows.Scan(&r.RuleID, &r.Symbol, &r.State.Fired, &r.State.Prev); err != nil {
			return err
		}
		st.RuleStates = append(st.RuleStates, r)
		return nil
	})
	if err == nil {
		err = query(ctx, s.db, `SELECT symbol, last_ts FROM symbol_state`, func(rows *sql.Rows) error {
			var y SymbolTS
			if err := rows.Scan(&y.Symbol, &y.LastTS); err != nil {
				return err
			}
			st.Symbols = append(st.Symbols, y)
			return nil
		})
	}
	if err == nil {
		err = query(ctx, s.db, `SELECT rule_id, symbol, last_date FROM daily_state`, func(rows *sql.Rows) error {
			var d DailyState
			if err := rows.Scan(&d.RuleID, &d.Symbol, &d.LastDate); err != nil {
				return err
			}
			st.Daily = append(st.Daily, d)
			return nil
		})
	}
	if err == nil {
		err = query(ctx, s.db, `SELECT rule_id, symbol, seen FROM news_state`, func(rows *sql.Rows) error {
			var n NewsState
			var seen string
			if err := rows.Scan(&n.RuleID, &n.Symbol, &seen); err != nil {
				return err
			}
			if err := json.Unmarshal([]byte(seen), &n.Seen); err != nil {
				return err
			}
			st.News = append(st.News, n)
			return nil
		})
	}
	return st, err
}

func (s *SQLite) Candles(ctx context.Context, symbol, interval string, n int) ([]market.Candle, error) {
	var cs []market.Candle
	err := query(ctx, s.db,
		`SELECT open_ts, open, high, low, close FROM candles WHERE symbol=? AND interval=? ORDER BY open_ts DESC LIMIT ?`,
		func(rows *sql.Rows) error {
			var c market.Candle
			if err := rows.Scan(&c.TS, &c.Open, &c.High, &c.Low, &c.Close); err != nil {
				return err
			}
			cs = append(cs, c)
			return nil
		}, symbol, interval, n)
	slices.Reverse(cs)
	return cs, err
}

func (s *SQLite) AlertsSince(ctx context.Context, user string, since time.Time) ([]alert.Alert, error) {
	out := []alert.Alert{}
	err := query(ctx, s.db,
		`SELECT alert_id, rule_id, symbol, triggered_at, detected_at, vals FROM alerts
		 WHERE user_id=? AND detected_at>=? ORDER BY detected_at, seq`,
		func(rows *sql.Rows) error {
			a := alert.Alert{UserID: user}
			var trig, det int64
			var vals []byte
			if err := rows.Scan(&a.ID, &a.RuleID, &a.Symbol, &trig, &det, &vals); err != nil {
				return err
			}
			a.Stored = vals
			a.TriggeredAt, a.DetectedAt = time.Unix(0, trig).UTC(), time.Unix(0, det).UTC()
			out = append(out, a)
			return nil
		}, user, since.UnixNano())
	return out, err
}

// Close releases the prepared statements; the database belongs to the caller.
func (s *SQLite) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, st := range s.stmts {
		if st != nil {
			_ = st.Close()
		}
	}
	return nil
}

func query(ctx context.Context, db *sqlite.DB, q string, row func(*sql.Rows) error, args ...any) error {
	rows, err := db.R.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := row(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

var _ Store = (*SQLite)(nil)
