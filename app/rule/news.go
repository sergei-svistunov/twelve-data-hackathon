package rule

import (
	"encoding/json"
	"fmt"
	"strings"
)

// NewsEnv is implemented by the Env of a news rule, which is evaluated once per fresh news item.
type NewsEnv interface {
	News(m *NewsMatch) (float64, bool)
}

// NewsMatch is the news operand: 1 when the news item being evaluated matches (its title contains
// Contains, ignoring case; any item when Contains is empty), else 0. Outside a news item it is unavailable.
type NewsMatch struct {
	Contains string
	lower    string
}

func (m *NewsMatch) Eval(env Env) (float64, bool) {
	if ne, ok := env.(NewsEnv); ok {
		return ne.News(m)
	}
	return 0, false
}

// Matches reports whether a news title matches.
func (m *NewsMatch) Matches(title string) bool {
	return m.lower == "" || strings.Contains(strings.ToLower(title), m.lower)
}

const maxNewsContains = 100

func parseNews(raw json.RawMessage, path string) (Operand, error) {
	if s := strings.TrimSpace(string(raw)); s == "{}" || s == "null" {
		return &NewsMatch{}, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("%s: must be an object: {} for any news item or {\"contains\": \"dividend\"}", path)
	}
	m := &NewsMatch{}
	for k, v := range obj {
		if k != "contains" {
			return nil, fmt.Errorf("%s: unexpected key %q (allowed: contains)", path, k)
		}
		if err := json.Unmarshal(v, &m.Contains); err != nil || strings.TrimSpace(m.Contains) == "" || len(m.Contains) > maxNewsContains {
			return nil, fmt.Errorf("%s.contains: must be a non-empty string of at most %d bytes, matched against the news title ignoring case", path, maxNewsContains)
		}
	}
	m.Contains = strings.TrimSpace(m.Contains)
	m.lower = strings.ToLower(m.Contains)
	return m, nil
}
