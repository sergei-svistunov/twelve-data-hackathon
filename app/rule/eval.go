package rule

// Relation of left to right at the previous evaluation of a crossing comparison.
const (
	relUnknown uint8 = iota
	relLess
	relEqual
	relGreater
)

// State is the per (rule, symbol) memory that makes alerts edge-triggered.
type State struct {
	Fired bool
	Prev  []uint8
}

func (r *Rule) NewState() State {
	return State{Prev: make([]uint8, r.slots)}
}

// Step evaluates the condition on env and reports whether the rule fires now:
// the condition is true and was false (or never seen) at the previous step.
// Every comparison is evaluated, with no short-circuit, so crossing memory stays current.
// While the outcome depends on an indicator whose history is still loading
// (WarmingEnv: a real symbol after a restart), the edge state keeps its value:
// resetting a restored Fired=true would fire a second time once it is back.
func (r *Rule) Step(env Env, st *State) (fire bool) {
	now, known := r.Cond.eval(env, st)
	if !known {
		return false
	}
	fire = now && !st.Fired
	st.Fired = now
	return fire
}

// Truth evaluates the condition without touching edge state; unknown is false.
func (r *Rule) Truth(env Env) bool {
	st := r.NewState()
	now, known := r.Cond.eval(env, &st)
	return now && known
}

// eval of a group uses three-valued logic: all is false if any child is false,
// any is true if any child is true; otherwise an unknown child makes it unknown.
func (g *Group) eval(env Env, st *State) (bool, bool) {
	decided, unknown := false, false
	for _, c := range g.Children {
		v, known := c.eval(env, st)
		switch {
		case !known:
			unknown = true
		case v != g.All:
			decided = true
		}
	}
	if decided {
		return !g.All, true
	}
	if unknown {
		return false, false
	}
	return g.All, true
}

func (c *Compare) eval(env Env, st *State) (bool, bool) {
	l, lok := c.Left.Eval(env)
	r, rok := c.Right.Eval(env)
	if !lok || !rok {
		// A missing indicator is unknown while its history may still arrive
		// (WarmingEnv) and leaves the crossing memory as it was; otherwise it
		// is false, like a missing field.
		_, li := c.Left.(*Indicator)
		_, ri := c.Right.(*Indicator)
		if w, ok := env.(WarmingEnv); ok && w.Warming() && (!lok && li || !rok && ri) {
			return false, false
		}
		if c.slot >= 0 {
			st.Prev[c.slot] = relUnknown
		}
		return false, true
	}
	switch c.Op {
	case Gt:
		return l > r, true
	case Gte:
		return l >= r, true
	case Lt:
		return l < r, true
	case Lte:
		return l <= r, true
	}
	rel := relEqual
	if l < r {
		rel = relLess
	} else if l > r {
		rel = relGreater
	}
	prev := st.Prev[c.slot]
	st.Prev[c.slot] = rel
	if c.Op == CrossesAbove {
		return rel == relGreater && (prev == relLess || prev == relEqual), true
	}
	return rel == relLess && (prev == relGreater || prev == relEqual), true
}
