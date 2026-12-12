// Package tdtest helps tests fake the Twelve Data API.
package tdtest

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
)

// Batch makes a fake that answers one symbol per request answer batched
// requests (symbol=A,B) the way the API does: an object keyed by each symbol
// as sent, holding that symbol's own answer or error.
func Batch(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		syms := strings.Split(r.URL.Query().Get("symbol"), ",")
		if len(syms) < 2 {
			h.ServeHTTP(w, r)
			return
		}
		out := make(map[string]json.RawMessage, len(syms))
		for _, s := range syms {
			q := r.URL.Query()
			q.Set("symbol", s)
			one := r.Clone(r.Context())
			one.URL.RawQuery = q.Encode()
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, one)
			body := bytes.TrimSpace(rec.Body.Bytes())
			if rec.Code >= 400 || !json.Valid(body) {
				body, _ = json.Marshal(map[string]any{"code": rec.Code, "message": http.StatusText(rec.Code), "status": "error"})
			}
			out[s] = body
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
}
