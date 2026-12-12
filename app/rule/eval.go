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
func (r *Rule) Step(env Env, st *State) (fire bool) {
	now := r.Cond.eval(env, st)
	fire = now && !st.Fired
	st.Fired = now
	return fire
}

// Truth evaluates the condition without touching edge state (for diagnostics).
func (r *Rule) Truth(env Env) bool {
	st := r.NewState()
	return r.Cond.eval(env, &st)
}

func (g *Group) eval(env Env, st *State) bool {
	if g.All {
		res := true
		for _, c := range g.Children {
			if !c.eval(env, st) {
				res = false
			}
		}
		return res
	}
	res := false
	for _, c := range g.Children {
		if c.eval(env, st) {
			res = true
		}
	}
	return res
}

func (c *Compare) eval(env Env, st *State) bool {
	l, lok := c.Left.Eval(env)
	r, rok := c.Right.Eval(env)
	if !lok || !rok {
		if c.slot >= 0 {
			st.Prev[c.slot] = relUnknown
		}
		return false
	}
	switch c.Op {
	case Gt:
		return l > r
	case Gte:
		return l >= r
	case Lt:
		return l < r
	case Lte:
		return l <= r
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
		return rel == relGreater && (prev == relLess || prev == relEqual)
	}
	return rel == relLess && (prev == relGreater || prev == relEqual)
}
