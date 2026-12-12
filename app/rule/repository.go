package rule

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"events/app/platform/sqlite"
)

var ErrNotFound = errors.New("rule not found")

type Repository struct{ db *sqlite.DB }

func NewRepository(db *sqlite.DB) *Repository { return &Repository{db: db} }

func (r *Repository) Insert(ctx context.Context, user string, ru *Rule) error {
	syms, _ := json.Marshal(ru.Symbols)
	_, err := r.db.W.ExecContext(ctx,
		`INSERT INTO rules (id, user_id, name, symbols, condition, created_at) VALUES (?,?,?,?,?,?)`,
		ru.ID, user, ru.Name, string(syms), string(ru.Condition), ru.CreatedAt.UnixNano())
	return err
}

// Delete removes the rule and its edge state; reports whether it existed for that user.
func (r *Repository) Delete(ctx context.Context, user, id string) (bool, error) {
	found := false
	err := r.db.Tx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM rules WHERE id=? AND user_id=?`, id, user)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		found = n > 0
		if found {
			_, err = tx.ExecContext(ctx, `DELETE FROM rule_state WHERE rule_id=?`, id)
		}
		return err
	})
	return found, err
}

type Stored struct {
	User string
	Rule *Rule
}

func scan(rows *sql.Rows) (Stored, error) {
	var (
		s              Stored
		id, name, syms string
		cond           string
		created        int64
	)
	if err := rows.Scan(&id, &s.User, &name, &syms, &cond, &created); err != nil {
		return s, err
	}
	var symbols []string
	if err := json.Unmarshal([]byte(syms), &symbols); err != nil {
		return s, err
	}
	ru, err := Build(Request{Name: name, Symbols: symbols, Condition: json.RawMessage(cond)})
	if err != nil {
		return s, &staleError{id: id, err: err}
	}
	ru.ID, ru.CreatedAt = id, time.Unix(0, created).UTC()
	s.Rule = ru
	return s, nil
}

// staleError marks a stored rule that no longer passes validation (it was
// saved by an older, laxer version). Lists skip it so one row cannot stop the
// service from starting; Get still reports it.
type staleError struct {
	id  string
	err error
}

func (e *staleError) Error() string { return "stored rule " + e.id + ": " + e.err.Error() }

func (e *staleError) Unwrap() error { return ErrStale }

// ErrStale is returned for a stored rule that no longer passes validation.
var ErrStale = errors.New("rule no longer passes validation; delete it and create it again")

func skipStale(err error) bool {
	var st *staleError
	if errors.As(err, &st) {
		slog.Warn("skipping stored rule that no longer validates", "rule_id", st.id, "err", st.err)
		return true
	}
	return false
}

const selectRules = `SELECT id, user_id, name, symbols, condition, created_at FROM rules`

func (r *Repository) ListByUser(ctx context.Context, user string) ([]*Rule, error) {
	rows, err := r.db.R.QueryContext(ctx, selectRules+` WHERE user_id=? ORDER BY seq`, user)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []*Rule{}
	for rows.Next() {
		s, err := scan(rows)
		if skipStale(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, s.Rule)
	}
	return out, rows.Err()
}

func (r *Repository) Get(ctx context.Context, user, id string) (*Rule, error) {
	rows, err := r.db.R.QueryContext(ctx, selectRules+` WHERE user_id=? AND id=?`, user, id)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return nil, ErrNotFound
	}
	s, err := scan(rows)
	return s.Rule, err
}

func (r *Repository) All(ctx context.Context) ([]Stored, error) {
	rows, err := r.db.R.QueryContext(ctx, selectRules+` ORDER BY seq`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Stored
	for rows.Next() {
		s, err := scan(rows)
		if skipStale(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

type StateRow struct {
	RuleID string
	Symbol string
	State  State
}

func (r *Repository) LoadStates(ctx context.Context) ([]StateRow, error) {
	rows, err := r.db.R.QueryContext(ctx, `SELECT rule_id, symbol, fired, prev FROM rule_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []StateRow
	for rows.Next() {
		var sr StateRow
		var fired int
		var prev []byte
		if err := rows.Scan(&sr.RuleID, &sr.Symbol, &fired, &prev); err != nil {
			return nil, err
		}
		sr.State = State{Fired: fired != 0, Prev: prev}
		out = append(out, sr)
	}
	return out, rows.Err()
}

func SaveState(ctx context.Context, q sqlite.Querier, ruleID, symbol string, st *State) error {
	fired := 0
	if st.Fired {
		fired = 1
	}
	_, err := q.ExecContext(ctx,
		`INSERT INTO rule_state (rule_id, symbol, fired, prev) VALUES (?,?,?,?)
		 ON CONFLICT(rule_id, symbol) DO UPDATE SET fired=excluded.fired, prev=excluded.prev`,
		ruleID, symbol, fired, st.Prev)
	return err
}
