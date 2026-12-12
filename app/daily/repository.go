package daily

import (
	"context"
	"database/sql"

	"events/app/alert"
	"events/app/platform/sqlite"
	"events/app/rule"
)

type Repository struct{ db *sqlite.DB }

func NewRepository(db *sqlite.DB) *Repository { return &Repository{db: db} }

// Saved is the persisted progress of one (rule, symbol): its edge state and the last evaluated candle.
type Saved struct {
	State rule.State
	Last  string
}

type slotKey struct{ rule, symbol string }

func (r *Repository) Load(ctx context.Context) (map[slotKey]Saved, error) {
	rows, err := r.db.R.QueryContext(ctx,
		`SELECT d.rule_id, d.symbol, d.last_date, s.fired, s.prev FROM daily_state d
		 JOIN rule_state s ON s.rule_id = d.rule_id AND s.symbol = d.symbol`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[slotKey]Saved{}
	for rows.Next() {
		var k slotKey
		var sv Saved
		var fired int
		if err := rows.Scan(&k.rule, &k.symbol, &sv.Last, &fired, &sv.State.Prev); err != nil {
			return nil, err
		}
		sv.State.Fired = fired != 0
		out[k] = sv
	}
	return out, rows.Err()
}

// Outcome is the result of evaluating one (rule, symbol) on new candles.
type Outcome struct {
	RuleID, Symbol string
	State          rule.State
	Last           string
	Alerts         []alert.Alert
}

// Save commits alerts together with the edge state and the last evaluated candle that produced them,
// so after a crash a candle is either fully evaluated or not at all.
func (r *Repository) Save(ctx context.Context, outs []Outcome) error {
	return r.db.Tx(ctx, func(tx *sql.Tx) error {
		for i := range outs {
			o := &outs[i]
			for j := range o.Alerts {
				if err := alert.Insert(ctx, tx, &o.Alerts[j]); err != nil {
					return err
				}
			}
			if err := rule.SaveState(ctx, tx, o.RuleID, o.Symbol, &o.State); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO daily_state (rule_id, symbol, last_date) VALUES (?,?,?)
				 ON CONFLICT(rule_id, symbol) DO UPDATE SET last_date=excluded.last_date`,
				o.RuleID, o.Symbol, o.Last); err != nil {
				return err
			}
		}
		return nil
	})
}

func (r *Repository) DeleteRule(ctx context.Context, ruleID string) error {
	return r.db.Tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM daily_state WHERE rule_id=?`, ruleID); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `DELETE FROM rule_state WHERE rule_id=?`, ruleID)
		return err
	})
}
