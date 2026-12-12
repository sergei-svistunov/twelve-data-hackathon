package daily

import "testing"

func (m *fakeMarket) setEarnings(sym, doc string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.earnings[sym] = doc
}

// A newly published earnings report is picked up with the first candle that closes after it.
func TestNewEarningsReportFires(t *testing.T) {
	h := newHarness(t)
	h.mkt.candles["AAPL"] = calendar(30, 200)
	h.mkt.earnings["AAPL"] = `{"earnings":[{"date":"2026-07-30","eps_estimate":1.89,"eps_actual":1.80,"surprise_prc":-4.76}]}`
	h.start()
	surprise := h.create("u1", `{"symbols":["AAPL"],"condition":{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":5}}}`)
	beat := h.create("u1", `{"symbols":["AAPL"],"condition":{"left":{"field":"earnings.earnings.0.eps_actual"},"op":"gt","right":{"field":"earnings.earnings.0.eps_estimate"}}}`)
	h.waitEvaluated(surprise.ID, "AAPL", "2026-12-11")
	h.waitEvaluated(beat.ID, "AAPL", "2026-12-11")
	if a, b := h.alerts(surprise.ID), h.alerts(beat.ID); len(a)+len(b) != 0 {
		t.Fatalf("a miss must not fire: %+v %+v", a, b)
	}

	h.mkt.setEarnings("AAPL", `{"earnings":[{"date":"2026-12-12","eps_estimate":1.98,"eps_actual":2.1,"surprise_prc":6.06},{"date":"2026-07-30","eps_estimate":1.89,"eps_actual":1.80,"surprise_prc":-4.76}]}`)
	d := h.nextDay(map[string]float64{"AAPL": 201})
	h.waitEvaluated(surprise.ID, "AAPL", d)
	h.waitEvaluated(beat.ID, "AAPL", d)
	a := h.alerts(surprise.ID)
	if len(a) != 1 || a[0].triggered != d+"T00:00:00Z" || a[0].vals["earnings.earnings.0.surprise_prc"] != 6.06 {
		t.Fatalf("new report with a 6.06%% surprise: %+v", a)
	}
	b := h.alerts(beat.ID)
	if len(b) != 1 || b[0].vals["earnings.earnings.0.eps_actual"] != 2.1 || b[0].vals["earnings.earnings.0.eps_estimate"] != 1.98 {
		t.Fatalf("eps_actual above eps_estimate: %+v", b)
	}

	d = h.nextDay(map[string]float64{"AAPL": 202})
	h.waitEvaluated(surprise.ID, "AAPL", d)
	if a := h.alerts(surprise.ID); len(a) != 1 {
		t.Fatalf("the same report fired again: %+v", a)
	}
}
