package ui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestServesIndexAndAssets(t *testing.T) {
	r := gin.New()
	NewController().Register(r.Group("/"))
	for path, want := range map[string]string{"/": "Market alerts", "/static/app.js": "createRule", "/static/bootstrap.min.css": "Bootstrap"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != 200 || !strings.Contains(w.Body.String(), want) {
			t.Errorf("%s: status %d, missing %q", path, w.Code, want)
		}
	}
}
