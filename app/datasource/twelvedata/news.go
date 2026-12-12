package twelvedata

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/url"
	"sort"
	"strconv"
	"time"
)

// NewsItem is one press release about a symbol.
type NewsItem struct {
	ID        string
	Title     string
	Source    string
	Published time.Time
}

// NewsPageSize is the largest page /press_releases serves; one page costs one credit whatever its size.
const NewsPageSize = 10

// PressReleases returns one page (from 1, newest first) of the press releases about symbol. It is never
// cached: every call is a poll for news. Symbols without press releases (crypto, forex, ETFs) return none.
func (c *Client) PressReleases(ctx context.Context, symbol string, page int) ([]NewsItem, error) {
	q := url.Values{"symbol": {symbol}, "outputsize": {strconv.Itoa(NewsPageSize)}, "page": {strconv.Itoa(page)}}
	body, err := c.get(ctx, "press_releases", q)
	if err != nil {
		return nil, err
	}
	var doc struct {
		Items []struct {
			ID       string `json:"id"`
			Datetime string `json:"datetime"`
			Title    string `json:"title"`
			Source   string `json:"source"`
		} `json:"press_releases"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("twelvedata: press_releases %s: %w", symbol, err)
	}
	out := make([]NewsItem, 0, len(doc.Items))
	for _, it := range doc.Items {
		t, ok := parseNewsTime(it.Datetime)
		if it.ID == "" || !ok {
			continue
		}
		out = append(out, NewsItem{ID: it.ID, Title: html.UnescapeString(it.Title), Source: it.Source, Published: t})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Published.After(out[j].Published) })
	return out, nil
}

// parseNewsTime reads the API's ISO 8601 datetime; one without a zone is UTC.
func parseNewsTime(s string) (time.Time, bool) {
	for _, layout := range [...]string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}
