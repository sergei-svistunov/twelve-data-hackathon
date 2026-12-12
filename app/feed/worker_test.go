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

func TestRefsIgnoreCase(t *testing.T) {
	w := NewWorker("", nil, nil)
	w.Subscribe([]string{"btc/usd"})
	w.Subscribe([]string{"BTC/USD", "SUPERf/USD"})
	w.Unsubscribe([]string{"btc/usd"})
	if w.refs["BTC/USD"] != 1 || len(w.drop) != 0 {
		t.Fatalf("one user still wants BTC/USD: refs %v, drop %v", w.refs, w.drop)
	}
	if w.spell["BTC/USD"] != "btc/usd" || w.spell["SUPERF/USD"] != "SUPERf/USD" {
		t.Fatalf("the first spelling is what the server gets: %v", w.spell)
	}
	w.Unsubscribe([]string{"Btc/Usd"})
	if !w.drop["BTC/USD"] {
		t.Fatalf("the last reference is gone: drop %v", w.drop)
	}
}
