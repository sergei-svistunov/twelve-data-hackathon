// Package news runs news rules: each symbol with news rules is polled for press releases, shared by
// every rule on it, and a rule is evaluated once for every item published after it was created.
package news

import (
	"slices"
	"sort"
	"time"

	"events/app/alert"
	"events/app/backtest"
	"events/app/daily"
	"events/app/datasource/twelvedata"
	"events/app/rule"
)

// maxSeen bounds the item ids remembered per (rule, symbol); it spans several API pages, so an item
// still served by the API is never forgotten while newer ones keep arriving.
const maxSeen = 64

// Fresh returns the items of a poll that a rule has not evaluated yet, oldest first: those published
// after the rule was created and not seen before.
func Fresh(items []twelvedata.NewsItem, created time.Time, seen []string) []twelvedata.NewsItem {
	var out []twelvedata.NewsItem
	for _, it := range items {
		if it.Published.After(created) && !slices.Contains(seen, it.ID) {
			out = append(out, it)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Published.Before(out[j].Published) })
	return out
}

// Remember adds the ids of evaluated items to seen, newest first, keeping at most maxSeen.
func Remember(seen []string, evaluated []twelvedata.NewsItem) []string {
	out := make([]string, 0, min(len(seen)+len(evaluated), maxSeen))
	for i := len(evaluated) - 1; i >= 0 && len(out) < maxSeen; i-- {
		out = append(out, evaluated[i].ID)
	}
	for _, id := range seen {
		if len(out) == maxSeen {
			break
		}
		out = append(out, id)
	}
	return out
}

// Env is the rule.Env of one news item. Day and Fields are the symbol's latest closed daily candle and
// fundamentals, set only for rules that compare them.
type Env struct {
	Item   *twelvedata.NewsItem
	Day    *backtest.Day
	Fields map[string]float64
}

func (e Env) News(m *rule.NewsMatch) (float64, bool) {
	if m.Matches(e.Item.Title) {
		return 1, true
	}
	return 0, true
}

func (e Env) Price() (float64, bool) {
	if e.Day == nil {
		return 0, false
	}
	return e.Day.Close, true
}

func (e Env) Indicator(ind *rule.Indicator) (float64, bool) {
	if e.Day == nil {
		return 0, false
	}
	v, ok := e.Day.Indicators[ind.Key]
	return v, ok
}

func (e Env) Field(path string) (float64, bool) {
	v, ok := e.Fields[path]
	return v, ok
}

// Evaluate returns the alerts a rule fires on the fresh items of a symbol: one per item for which the
// condition holds. triggered_at is the item's publication time (never after detection).
func Evaluate(user string, r *rule.Rule, sym string, fresh []twelvedata.NewsItem, snap *daily.Snapshot, detected time.Time) []alert.Alert {
	env := Env{}
	if snap != nil {
		if n := len(snap.Days); n > 0 {
			env.Day = &snap.Days[n-1]
		}
		env.Fields = snap.Fields
	}
	var out []alert.Alert
	for i := range fresh {
		env.Item = &fresh[i]
		if !r.Truth(env) {
			continue
		}
		out = append(out, alert.Alert{
			ID: alert.NewID(), UserID: user, RuleID: r.ID, Symbol: sym,
			TriggeredAt: minTime(env.Item.Published, detected), DetectedAt: detected, Values: values(r, env),
		})
	}
	return out
}

func values(r *rule.Rule, env Env) map[string]any {
	it := env.Item
	vals := map[string]any{"news_id": it.ID, "title": it.Title, "published_at": it.Published.UTC().Format(time.RFC3339)}
	if it.Source != "" {
		vals["source"] = it.Source
	}
	if env.Day != nil {
		vals["price"] = env.Day.Close
		for _, ind := range r.Indicators {
			if v, ok := env.Day.Indicators[ind.Key]; ok {
				vals[ind.Key] = v
			}
		}
	}
	for _, f := range r.Fields {
		if v, ok := env.Fields[f.Path]; ok {
			vals[f.Path] = v
		}
	}
	return vals
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b.UTC()
	}
	return a.UTC()
}
