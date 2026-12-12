package daily

import (
	"context"

	"events/app/alert"
	"events/app/rule"
	"events/app/store"
)

type Repository struct{ st store.Store }

func NewRepository(st store.Store) *Repository { return &Repository{st: st} }

// Saved is the persisted progress of one (rule, symbol): its edge state and the last evaluated candle.
type Saved struct {
	State rule.State
	Last  string
}

type slotKey struct{ rule, symbol string }

func (r *Repository) Load(ctx context.Context) (map[slotKey]Saved, error) {
	st, err := r.st.Load(ctx)
	if err != nil {
		return nil, err
	}
	states := make(map[slotKey]rule.State, len(st.RuleStates))
	for _, s := range st.RuleStates {
		states[slotKey{s.RuleID, s.Symbol}] = s.State
	}
	out := make(map[slotKey]Saved, len(st.Daily))
	for _, d := range st.Daily {
		k := slotKey{d.RuleID, d.Symbol}
		if s, ok := states[k]; ok {
			out[k] = Saved{State: s, Last: d.LastDate}
		}
	}
	return out, nil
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
	var b store.Batch
	for i := range outs {
		o := &outs[i]
		b.Alerts = append(b.Alerts, o.Alerts...)
		b.RuleStates = append(b.RuleStates, store.RuleState{RuleID: o.RuleID, Symbol: o.Symbol, State: o.State})
		b.Daily = append(b.Daily, store.DailyState{RuleID: o.RuleID, Symbol: o.Symbol, LastDate: o.Last})
	}
	return r.st.Commit(ctx, &b)
}

func (r *Repository) DeleteRule(ctx context.Context, ruleID string) error {
	return r.st.Commit(ctx, &store.Batch{DeleteRules: []string{ruleID}})
}
