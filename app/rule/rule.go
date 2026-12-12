package rule

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"
)

// Mode says which data drives a rule.
type Mode uint8

const (
	// Stream rules run on every tick; intraday indicators are computed from ticks.
	Stream Mode = iota + 1
	// Daily rules run once per closed daily candle on REST data.
	Daily
	// News rules run once per fresh news item of a symbol.
	News
)

func (m Mode) String() string {
	switch m {
	case Daily:
		return "daily"
	case News:
		return "news"
	}
	return "stream"
}

type Rule struct {
	ID        string
	Name      string
	Symbols   []string
	Condition json.RawMessage
	CreatedAt time.Time

	Cond  Node
	Mode  Mode
	slots int

	Indicators []*Indicator
	Fields     []Field
	// DailyData is set on a news rule that also compares the price, indicators or fields of the latest daily candle.
	DailyData bool
}

// Slots is the number of crossing comparisons, i.e. the length of State.Prev.
func (r *Rule) Slots() int { return r.slots }

type Request struct {
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
}

const (
	maxSymbols     = 1000
	maxNameLen     = 200
	maxSymbolBytes = 64 // as in /eval/ticks
)

// Parse validates a rule request. The error text names the JSON path to fix.
func Parse(body []byte) (*Rule, error) {
	var req Request
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&req); err != nil {
		return nil, errors.New(JSONError(err))
	}
	if dec.More() {
		return nil, errors.New("invalid JSON: unexpected data after the rule object")
	}
	return Build(req)
}

// JSONError explains a request decoding error by the JSON path to fix instead
// of the Go type it failed to fill.
func JSONError(err error) string {
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) && typeErr.Field != "" {
		return fmt.Sprintf("%s: must be %s, got a JSON %s", typeErr.Field, jsonKind(typeErr.Type.Kind()), typeErr.Value)
	}
	return "invalid JSON: " + err.Error()
}

// SymbolKey is how ticks are matched to rules: Twelve Data symbols ignore case
// (eur/usd is EUR/USD, and some, like SUPERf/USD, are mixed case), so they are
// compared upper-cased; EVAL: names are matched exactly as sent. Rules and
// alerts keep the spelling the user sent.
func SymbolKey(s string) string {
	if strings.HasPrefix(s, "EVAL:") {
		return s
	}
	return strings.ToUpper(s)
}

func jsonKind(k reflect.Kind) string {
	switch k {
	case reflect.Slice, reflect.Array:
		return "an array"
	case reflect.String:
		return "a string"
	case reflect.Map, reflect.Struct:
		return "an object"
	default:
		return "a number"
	}
}

func Build(req Request) (*Rule, error) {
	if len(req.Symbols) == 0 {
		return nil, errors.New("symbols: must contain at least one symbol, e.g. [\"EUR/USD\"]")
	}
	if len(req.Symbols) > maxSymbols {
		return nil, fmt.Errorf("symbols: at most %d symbols per rule", maxSymbols)
	}
	if len(req.Name) > maxNameLen {
		return nil, fmt.Errorf("name: at most %d characters", maxNameLen)
	}
	seen := make(map[string]bool, len(req.Symbols))
	symbols := make([]string, 0, len(req.Symbols))
	for i, s := range req.Symbols {
		s = strings.TrimSpace(s)
		if s == "" || len(s) > maxSymbolBytes || strings.ContainsAny(s, " \t\r\n\",") {
			return nil, fmt.Errorf("symbols[%d]: %q is not a valid symbol", i, s)
		}
		if k := SymbolKey(s); !seen[k] {
			seen[k] = true
			symbols = append(symbols, s)
		}
	}
	if len(req.Condition) == 0 || string(req.Condition) == "null" {
		return nil, errors.New("condition: required")
	}
	p := &parser{}
	cond, err := p.node(req.Condition, "condition", 1)
	if err != nil {
		return nil, err
	}
	r := &Rule{Name: req.Name, Symbols: symbols, Condition: compact(req.Condition), Cond: cond, slots: p.slots}
	if err := r.classify(); err != nil {
		return nil, err
	}
	return r, nil
}

func compact(raw json.RawMessage) json.RawMessage {
	var b bytes.Buffer
	if json.Compact(&b, raw) != nil {
		return raw
	}
	return b.Bytes()
}

func (r *Rule) hasEval() bool {
	for _, s := range r.Symbols {
		if strings.HasPrefix(s, "EVAL:") {
			return true
		}
	}
	return false
}

// classify decides the Mode and collects the data the rule needs.
func (r *Rule) classify() error {
	seen := map[string]bool{}
	var daily, intraday, news, price bool
	var firstIntraday, firstDaily, crossing string
	walk(r.Cond, func(c *Compare) {
		if c.Op.crossing() {
			crossing = c.Op.String()
		}
		for _, o := range []Operand{c.Left, c.Right} {
			switch v := o.(type) {
			case *Indicator:
				if v.Daily() {
					daily = true
					firstDaily = v.Name + "/" + v.Interval
				} else {
					intraday = true
					firstIntraday = v.Name + "/" + v.Interval
				}
				if !seen[v.Key] {
					seen[v.Key] = true
					r.Indicators = append(r.Indicators, v)
				}
			case Field:
				daily = true
				firstDaily = "field " + v.Path
				r.Fields = append(r.Fields, v)
			case Price:
				price = true
			case *NewsMatch:
				news = true
			}
		}
	})
	switch {
	case news && intraday:
		return fmt.Errorf("condition: a news rule is evaluated on the latest daily candle, so indicator %s cannot be used; use interval \"1day\" or create a separate stream rule", firstIntraday)
	case news && crossing != "":
		return fmt.Errorf("condition: %s cannot be used in a news rule (it is evaluated once per news item, not on a series); use gt, gte, lt or lte", crossing)
	case news && r.hasEval():
		return errors.New("symbols: EVAL: symbols only get ticks from /eval/ticks, so a news rule never fires on them; use real symbols")
	case news:
		r.Mode = News
		r.DailyData = daily || price
		return nil
	case daily && intraday:
		return fmt.Errorf("condition: cannot mix intraday indicator %s with daily data %s in one rule; create two rules", firstIntraday, firstDaily)
	case daily && r.hasEval():
		return fmt.Errorf("symbols: EVAL: symbols have no daily candles or fundamentals (they only get ticks from /eval/ticks), so %s cannot be used; use an intraday interval", firstDaily)
	case daily:
		r.Mode = Daily
		return nil
	}
	r.Mode = Stream
	for _, ind := range r.Indicators {
		if !StreamIndicators[ind.Name] {
			return fmt.Errorf("condition: indicator %q is not supported on the stream (supported: sma, ema, rsi, macd, bbands, roc); use interval \"1day\" for a daily rule", ind.Name)
		}
	}
	return nil
}
