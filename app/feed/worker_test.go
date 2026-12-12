package feed

import (
	"errors"
	"strings"
	"testing"
)

func TestRedactHidesAPIKey(t *testing.T) {
	err := errors.New(`failed to WebSocket dial: Get "https://ws.twelvedata.com/v1/quotes/price?apikey=SECRET123&x=1": EOF`)
	got := redact(err)
	if strings.Contains(got, "SECRET123") || !strings.Contains(got, "apikey=REDACTED&x=1") {
		t.Fatalf("not redacted: %s", got)
	}
}
