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

// Delete removes the rule; reports whether it existed for that user. Its
// state belongs to the store and is dropped by whatever ran the rule.
func (r *Repository) Delete(ctx context.Context, user, id string) (bool, error) {
	res, err := r.db.W.ExecContext(ctx, `DELETE FROM rules WHERE id=? AND user_id=?`, id, user)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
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

// IDs returns the id of every stored rule, stale ones included: their state
// must survive until they are deleted, since a later build may load them again.
func (r *Repository) IDs(ctx context.Context) (map[string]bool, error) {
	rows, err := r.db.R.QueryContext(ctx, `SELECT id FROM rules`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	ids := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids[id] = true
	}
	return ids, rows.Err()
}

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
