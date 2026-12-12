package twelvedata

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

func TestPressReleasesIsNeverCached(t *testing.T) {
	c, _, hits := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/press_releases" || q.Get("symbol") != "MSFT" || q.Get("outputsize") != "10" || q.Get("page") != "2" {
			t.Errorf("unexpected request %s", r.URL)
		}
		_, _ = w.Write([]byte(`{"press_releases":[
			{"id":"b","datetime":"2026-12-08T13:30:00","title":"Faruqi &amp; Faruqi","body":"<p>x</p>","source":"Wire","language":["en"]},
			{"id":"a","datetime":"2026-12-02T22:37:00Z","title":"Earlier","body":"<p>y</p>","source":"","language":["en"]},
			{"id":"","datetime":"2026-12-01T00:00:00Z","title":"no id"},
			{"id":"c","datetime":"yesterday","title":"bad time"}],"status":"ok","pagination":{"current_page":1,"per_page":10}}`))
	})
	for i := 0; i < 2; i++ {
		items, err := c.PressReleases(context.Background(), "MSFT", 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(items) != 2 || items[0].ID != "b" || items[0].Title != "Faruqi & Faruqi" || items[0].Source != "Wire" || !items[0].Published.Equal(time.Date(2026, 12, 8, 13, 30, 0, 0, time.UTC)) || items[1].Title != "Earlier" {
			t.Fatalf("items: %+v", items)
		}
	}
	if hits.Load() != 2 {
		t.Fatalf("every call is a poll: %d requests, want 2", hits.Load())
	}
}

func TestPressReleasesUnknownSymbol(t *testing.T) {
	c, _, _ := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":404,"message":"**symbol** or **figi** parameter is missing or invalid.","status":"error"}`))
	})
	_, err := c.PressReleases(context.Background(), "NOPE", 1)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || !apiErr.NotFound() {
		t.Fatalf("want a not-found API error, got %v", err)
	}
}
