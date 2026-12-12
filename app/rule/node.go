package rule

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

type Op uint8

const (
	Gt Op = iota + 1
	Gte
	Lt
	Lte
	CrossesAbove
	CrossesBelow
)

var opNames = map[string]Op{
	"gt": Gt, "gte": Gte, "lt": Lt, "lte": Lte,
	"crosses_above": CrossesAbove, "crosses_below": CrossesBelow,
}

func opList() string {
	names := make([]string, 0, len(opNames))
	for k := range opNames {
		names = append(names, k)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

func (o Op) String() string {
	for k, v := range opNames {
		if v == o {
			return k
		}
	}
	return "unknown"
}

func (o Op) crossing() bool { return o == CrossesAbove || o == CrossesBelow }

// Node is a condition tree: *Group (all/any) or *Compare.
type Node interface {
	// eval reports the value and whether it is known.
	eval(env Env, st *State) (bool, bool)
}

type Group struct {
	All      bool
	Children []Node
}

type Compare struct {
	Left, Right Operand
	Op          Op
	slot        int // index into State.prev for crossing ops, else -1
}

const maxDepth = 16

type parser struct {
	slots int
}

func (p *parser) node(raw json.RawMessage, path string, depth int) (Node, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("%s: condition nested deeper than %d levels", path, maxDepth)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("%s: must be an object with \"all\", \"any\" or \"left\"/\"op\"/\"right\"", path)
	}
	_, hasAll := obj["all"]
	_, hasAny := obj["any"]
	_, hasOp := obj["op"]
	_, hasLeft := obj["left"]
	_, hasRight := obj["right"]
	switch {
	case hasAll || hasAny:
		if hasAll && hasAny || hasOp || hasLeft || hasRight {
			return nil, fmt.Errorf("%s: use exactly one of \"all\", \"any\" or a comparison (\"left\", \"op\", \"right\")", path)
		}
		key := "all"
		if hasAny {
			key = "any"
		}
		for k := range obj {
			if k != key {
				return nil, fmt.Errorf("%s: unexpected key %q in a group (only %q)", path, k, key)
			}
		}
		var items []json.RawMessage
		if err := json.Unmarshal(obj[key], &items); err != nil || items == nil {
			return nil, fmt.Errorf("%s.%s: must be an array of conditions", path, key)
		}
		if len(items) == 0 {
			return nil, fmt.Errorf("%s.%s: must contain at least one condition", path, key)
		}
		g := &Group{All: key == "all", Children: make([]Node, 0, len(items))}
		for i, it := range items {
			c, err := p.node(it, fmt.Sprintf("%s.%s[%d]", path, key, i), depth+1)
			if err != nil {
				return nil, err
			}
			g.Children = append(g.Children, c)
		}
		return g, nil
	case hasOp || hasLeft || hasRight:
		for k := range obj {
			if k != "op" && k != "left" && k != "right" {
				return nil, fmt.Errorf("%s: unexpected key %q in a comparison (allowed: left, op, right)", path, k)
			}
		}
		if !hasOp {
			return nil, fmt.Errorf("%s.op: required (one of: %s)", path, opList())
		}
		var name string
		if err := json.Unmarshal(obj["op"], &name); err != nil {
			return nil, fmt.Errorf("%s.op: must be a string (one of: %s)", path, opList())
		}
		op, ok := opNames[name]
		if !ok {
			return nil, fmt.Errorf("%s.op: unknown operator %q (expected one of: %s)", path, name, opList())
		}
		if !hasLeft {
			return nil, fmt.Errorf("%s.left: required", path)
		}
		if !hasRight {
			return nil, fmt.Errorf("%s.right: required", path)
		}
		l, err := parseOperand(obj["left"], path+".left")
		if err != nil {
			return nil, err
		}
		r, err := parseOperand(obj["right"], path+".right")
		if err != nil {
			return nil, err
		}
		c := &Compare{Left: l, Right: r, Op: op, slot: -1}
		if op.crossing() {
			c.slot = p.slots
			p.slots++
		}
		return c, nil
	}
	return nil, fmt.Errorf("%s: must contain \"all\", \"any\" or a comparison (\"left\", \"op\", \"right\")", path)
}

func walk(n Node, fn func(*Compare)) {
	switch v := n.(type) {
	case *Group:
		for _, c := range v.Children {
			walk(c, fn)
		}
	case *Compare:
		fn(v)
	}
}
