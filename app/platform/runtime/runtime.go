// Package runtime connects stored rules to what executes them.
package runtime

import (
	"events/app/daily"
	"events/app/engine"
	"events/app/feed"
	"events/app/rule"
)

type Runtime struct {
	Engine *engine.Engine
	Feed   *feed.Worker
	Daily  *daily.Worker
}

func (r *Runtime) RuleAdded(user string, ru *rule.Rule) {
	if ru.Mode == rule.Daily {
		r.Daily.Add(user, ru)
		return
	}
	r.Engine.AddRule(user, ru, nil)
	r.Feed.Subscribe(ru.Symbols)
}

func (r *Runtime) RuleRemoved(ru *rule.Rule) {
	if ru.Mode == rule.Daily {
		r.Daily.Remove(ru)
		return
	}
	r.Engine.RemoveRule(ru.ID, ru.Symbols)
	r.Feed.Unsubscribe(ru.Symbols)
}
