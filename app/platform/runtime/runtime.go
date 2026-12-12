// Package runtime connects stored rules to what executes them.
package runtime

import (
	"events/app/daily"
	"events/app/engine"
	"events/app/feed"
	"events/app/news"
	"events/app/rule"
)

type Runtime struct {
	Engine *engine.Engine
	Feed   *feed.Worker
	Daily  *daily.Worker
	News   *news.Worker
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
}
