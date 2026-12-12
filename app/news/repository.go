package news

import (
	"context"
	"database/sql"
	"encoding/json"

	"events/app/alert"
	"events/app/platform/sqlite"
)

type Repository struct{ db *sqlite.DB }

func NewRepository(db *sqlite.DB) *Repository { return &Repository{db: db} }

type slotKey struct{ rule, symbol string }

// Load returns the ids of the news items each (rule, symbol) has already evaluated.
func (r *Repository) Load(ctx context.Context) (map[slotKey][]string, error) {
	rows, err := r.db.R.QueryContext(ctx, `SELECT rule_id, symbol, seen FROM news_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[slotKey][]string{}
	for rows.Next() {
		var k slotKey
		var seen string
		if err := rows.Scan(&k.rule, &k.symbol, &seen); err != nil {
			return nil, err
		}
		var ids []string
		if err := json.Unmarshal([]byte(seen), &ids); err != nil {
			return nil, err
		}
		out[k] = ids
	}
	return out, rows.Err()
}

// Outcome is the result of evaluating one (rule, symbol) on its fresh news items.
type Outcome struct {
	RuleID, Symbol string
	Seen           []string
	Alerts         []alert.Alert
}

// Save commits alerts together with the ids of the items that produced them, so after a crash
// an item is either fully evaluated or not at all.
func (r *Repository) Save(ctx context.Context, outs []Outcome) error {
	return r.db.Tx(ctx, func(tx *sql.Tx) error {
		for i := range outs {
			o := &outs[i]
			for j := range o.Alerts {
				if err := alert.Insert(ctx, tx, &o.Alerts[j]); err != nil {
					return err
				}
			}
			seen, err := json.Marshal(o.Seen)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO news_state (rule_id, symbol, seen) VALUES (?,?,?)
				 ON CONFLICT(rule_id, symbol) DO UPDATE SET seen=excluded.seen`,
				o.RuleID, o.Symbol, string(seen)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (r *Repository) DeleteRule(ctx context.Context, ruleID string) error {
	_, err := r.db.W.ExecContext(ctx, `DELETE FROM news_state WHERE rule_id=?`, ruleID)
	return err
}
