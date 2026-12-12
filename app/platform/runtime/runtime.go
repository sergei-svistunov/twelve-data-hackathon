// Package runtime connects stored rules to what executes them.
package runtime

import (
	"context"
	"log/slog"

	"events/app/daily"
	"events/app/engine"
	"events/app/feed"
	"events/app/news"
	"events/app/rule"
	"events/app/store"
)

type Runtime struct {
	Engine *engine.Engine
	Feed   *feed.Worker
	Daily  *daily.Worker
	News   *news.Worker
	Store  store.Store
	Log    *slog.Logger
}

func (r *Runtime) RuleAdded(user string, ru *rule.Rule) {
	switch ru.Mode {
	case rule.Daily:
		r.Daily.Add(user, ru)
		return
	case rule.News:
		r.News.Add(user, ru)
		return
	}
	r.Engine.AddRule(user, ru, nil)
	r.Feed.Subscribe(ru.Symbols)
}

func (r *Runtime) RuleRemoved(ru *rule.Rule) {
	switch ru.Mode {
	case rule.Daily:
		r.Daily.Remove(ru)
		return
	case rule.News:
		r.News.Remove(ru)
		return
	}
	r.Engine.RemoveRule(ru.ID, ru.Symbols)
	r.Feed.Unsubscribe(ru.Symbols)
	// A shard commit still in flight may write the state back; such an orphan
	// is harmless (rule ids are never reused) and dropped at the next start.
	if err := r.Store.Commit(context.Background(), &store.Batch{DeleteRules: []string{ru.ID}}); err != nil {
		r.Log.Error("delete rule state", "rule", ru.ID, "err", err)
	}
}
