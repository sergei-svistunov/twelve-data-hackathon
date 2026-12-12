package rule

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
)

// Env supplies operand values for one (rule, symbol) evaluation. ok=false means
// the value is not available yet (no tick, indicator not warmed up, missing path).
type Env interface {
	Price() (float64, bool)
	Indicator(ind *Indicator) (float64, bool)
	Field(path string) (float64, bool)
}

// WarmingEnv is an Env whose missing indicator values may still arrive from a
// history fetch (real symbols after a restart). There a comparison with a
// missing indicator is unknown and leaves the edge state alone; elsewhere
// (EVAL: symbols, which have no history source) it is false, as the task says.
type WarmingEnv interface {
	Env
	Warming() bool
}

// Operand is one side of a comparison. A new operand kind is a new type that
// implements Operand plus one entry in operandParsers.
type Operand interface {
	Eval(env Env) (float64, bool)
}

type operandParser func(raw json.RawMessage, path string) (Operand, error)

var operandParsers = map[string]operandParser{
	"value":     parseConst,
	"price":     parsePrice,
	"indicator": parseIndicator,
	"field":     parseField,
	"news":      parseNews,
}

func operandKinds() string {
	kinds := make([]string, 0, len(operandParsers))
	for k := range operandParsers {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	return strings.Join(kinds, ", ")
}

func parseOperand(raw json.RawMessage, path string) (Operand, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, fmt.Errorf("%s: missing operand (expected an object with one of: %s)", path, operandKinds())
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("%s: operand must be an object with one of: %s", path, operandKinds())
	}
	if len(obj) != 1 {
		return nil, fmt.Errorf("%s: operand must have exactly one key out of: %s (got %d keys)", path, operandKinds(), len(obj))
	}
	for kind, body := range obj {
		p, ok := operandParsers[kind]
		if !ok {
			return nil, fmt.Errorf("%s: unknown operand %q (expected one of: %s)", path, kind, operandKinds())
		}
		return p(body, path+"."+kind)
	}
	panic("unreachable")
}

type Const struct{ V float64 }

func (c Const) Eval(Env) (float64, bool) { return c.V, true }

func parseConst(raw json.RawMessage, path string) (Operand, error) {
	var v float64
	if err := json.Unmarshal(raw, &v); err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return nil, fmt.Errorf("%s: must be a finite JSON number", path)
	}
	return Const{V: v}, nil
}

type Price struct{}

func (Price) Eval(env Env) (float64, bool) { return env.Price() }

func parsePrice(raw json.RawMessage, path string) (Operand, error) {
	if strings.TrimSpace(string(raw)) == "null" {
		return Price{}, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil || len(obj) > 0 {
		return nil, fmt.Errorf("%s: must be an empty object {}", path)
	}
	return Price{}, nil
}

type Field struct{ Path string }

func (f Field) Eval(env Env) (float64, bool) { return env.Field(f.Path) }

func parseField(raw json.RawMessage, path string) (Operand, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil || s == "" {
		return nil, fmt.Errorf("%s: must be a non-empty string like \"earnings.earnings.0.surprise_prc\"", path)
	}
	endpoint, _, _ := strings.Cut(s, ".")
	if !validEndpoint(endpoint) {
		return nil, fmt.Errorf("%s: endpoint %q must be a Twelve Data endpoint name in lower case, e.g. statistics, earnings, income_statement", path, endpoint)
	}
	if !strings.Contains(s, ".") {
		return nil, fmt.Errorf("%s: path must continue after the endpoint, e.g. %q", path, endpoint+".<field>")
	}
	return Field{Path: s}, nil
}

func (f Field) Endpoint() string {
	e, _, _ := strings.Cut(f.Path, ".")
	return e
}

// validEndpoint accepts any endpoint name, as the task asks; the name becomes a
// URL path segment, so only lower-case letters and underscores pass. An endpoint
// the API does not have answers 404, which makes the comparison false.
func validEndpoint(e string) bool {
	if e == "" || len(e) > 64 {
		return false
	}
	for _, c := range e {
		if (c < 'a' || c > 'z') && c != '_' {
			return false
		}
	}
	return true
}
