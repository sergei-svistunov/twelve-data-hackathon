package news

import (
	"context"

	"events/app/alert"
	"events/app/store"
)

type Repository struct{ st store.Store }

func NewRepository(st store.Store) *Repository { return &Repository{st: st} }

type slotKey struct{ rule, symbol string }

// Load returns the ids of the news items each (rule, symbol) has already evaluated.
func (r *Repository) Load(ctx context.Context) (map[slotKey][]string, error) {
	st, err := r.st.Load(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[slotKey][]string, len(st.News))
	for _, n := range st.News {
		out[slotKey{n.RuleID, n.Symbol}] = n.Seen
	}
	return out, nil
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
	var b store.Batch
	for i := range outs {
		o := &outs[i]
		b.Alerts = append(b.Alerts, o.Alerts...)
		b.News = append(b.News, store.NewsState{RuleID: o.RuleID, Symbol: o.Symbol, Seen: o.Seen})
	}
	return r.st.Commit(ctx, &b)
}

func (r *Repository) DeleteRule(ctx context.Context, ruleID string) error {
	return r.st.Commit(ctx, &store.Batch{DeleteRules: []string{ruleID}})
}
