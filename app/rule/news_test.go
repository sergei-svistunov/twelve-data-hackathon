package rule

import (
	"strings"
	"testing"
)

func TestParseNews(t *testing.T) {
	r, err := Parse([]byte(`{"symbols":["AAPL"],"condition":{"left":{"news":{}},"op":"gt","right":{"value":0}}}`))
	if err != nil || r.Mode != News || r.DailyData {
		t.Fatalf("plain news rule: err=%v mode=%v daily data=%v", err, r.Mode, r.DailyData)
	}
	r, err = Parse([]byte(`{"symbols":["AAPL"],"condition":{"all":[
		{"left":{"news":{"contains":" Dividend "}},"op":"gte","right":{"value":1}},
		{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}]}}`))
	if err != nil || r.Mode != News || !r.DailyData || len(r.Indicators) != 1 {
		t.Fatalf("news with a daily indicator: err=%v mode=%v daily data=%v", err, r.Mode, r.DailyData)
	}
	if r.Mode.String() != "news" {
		t.Fatalf("mode string %q", r.Mode.String())
	}
}

func TestParseNewsInvalid(t *testing.T) {
	cases := []struct{ name, cond, want string }{
		{"empty contains", `{"left":{"news":{"contains":" "}},"op":"gt","right":{"value":0}}`, "condition.left.news.contains: must be a non-empty string"},
		{"contains number", `{"left":{"news":{"contains":5}},"op":"gt","right":{"value":0}}`, "condition.left.news.contains"},
		{"unknown key", `{"left":{"news":{"source":"x"}},"op":"gt","right":{"value":0}}`, `condition.left.news: unexpected key "source"`},
		{"not object", `{"left":{"news":true},"op":"gt","right":{"value":0}}`, "condition.left.news: must be an object"},
		{"intraday", `{"all":[{"left":{"news":{}},"op":"gt","right":{"value":0}},{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}}]}`, "indicator rsi/5min cannot be used"},
		{"crossing", `{"all":[{"left":{"news":{}},"op":"gt","right":{"value":0}},{"left":{"price":{}},"op":"crosses_above","right":{"value":30}}]}`, "crosses_above cannot be used in a news rule"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse([]byte(`{"symbols":["AAPL"],"condition":` + c.cond + `}`))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want error containing %q, got %v", c.want, err)
			}
		})
	}
}

type newsEnv struct {
	fakeEnv
	title string
}

func (e *newsEnv) News(m *NewsMatch) (float64, bool) {
	if m.Matches(e.title) {
		return 1, true
	}
	return 0, true
}

func TestNewsOperand(t *testing.T) {
	r, err := Parse([]byte(`{"symbols":["AAPL"],"condition":{"left":{"news":{"contains":"dividend"}},"op":"gt","right":{"value":0}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if !r.Truth(&newsEnv{title: "Microsoft announces quarterly DIVIDEND"}) {
		t.Fatal("matching title must be true")
	}
	if r.Truth(&newsEnv{title: "Microsoft opens a new office"}) {
		t.Fatal("other title must be false")
	}
	if r.Truth(&fakeEnv{ok: true}) {
		t.Fatal("news is unavailable outside a news item")
	}
}
