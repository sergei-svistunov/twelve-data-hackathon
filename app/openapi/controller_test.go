package openapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestSpecIsValidJSONAndServed(t *testing.T) {
	r := gin.New()
	NewController().Register(r.Group("/"))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if w.Code != 200 {
		t.Fatalf("status %d", w.Code)
	}
	var doc struct {
		Paths map[string]any `json:"paths"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/users/{user_id}/rules", "/users/{user_id}/alerts", "/eval/ticks", "/users/{user_id}/rules/{rule_id}/backtest"} {
		if _, ok := doc.Paths[p]; !ok {
			t.Errorf("missing path %s", p)
		}
	}
}

func TestSwaggerUIIsServed(t *testing.T) {
	r := gin.New()
	NewController().Register(r.Group("/"))
	for path, want := range map[string]string{
		"/swagger":                             "/swagger/assets/swagger-ui-bundle.js",
		"/swagger/assets/init.js":              "/openapi.json",
		"/swagger/assets/swagger-ui-bundle.js": "SwaggerUIBundle",
		"/swagger/assets/swagger-ui.css":       ".swagger-ui",
	} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != 200 || !strings.Contains(w.Body.String(), want) {
			t.Errorf("%s: status %d, %d bytes", path, w.Code, w.Body.Len())
		}
	}
}
