package alert

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"math"
	"strconv"
	"time"
)

type Alert struct {
	ID          string         `json:"alert_id"`
	UserID      string         `json:"-"`
	RuleID      string         `json:"rule_id"`
	Symbol      string         `json:"symbol"`
	TriggeredAt time.Time      `json:"triggered_at"`
	DetectedAt  time.Time      `json:"detected_at"`
	Values      map[string]any `json:"values"`
	// Stored is the values as JSON; when set, Values is ignored. The engine
	// builds it directly and stores set it on read, so neither builds a map.
	Stored json.RawMessage `json:"-"`
}

// PriceValues is the values JSON of an alert fired by a price tick.
func PriceValues(price float64) json.RawMessage {
	b := make([]byte, 0, 32)
	b = append(b, `{"price":`...)
	return append(AppendFloatJSON(b, price), '}')
}

// AppendFloatJSON formats f as encoding/json does for float64; NaN and
// infinities, which JSON cannot hold, become null.
func AppendFloatJSON(b []byte, f float64) []byte {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return append(b, "null"...)
	}
	format := byte('f')
	if a := math.Abs(f); a != 0 && (a < 1e-6 || a >= 1e21) {
		format = 'e'
	}
	b = strconv.AppendFloat(b, f, format, -1, 64)
	if format == 'e' {
		// e-09 becomes e-9, as encoding/json writes it.
		if n := len(b); n >= 4 && b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
			b[n-2] = b[n-1]
			b = b[:n-1]
		}
	}
	return b
}

// ValuesJSON returns the values as JSON: Stored when set.
func (a *Alert) ValuesJSON() (json.RawMessage, error) {
	if a.Stored != nil {
		return a.Stored, nil
	}
	return json.Marshal(a.Values)
}

func NewID() string {
	var b [8]byte
	rand.Read(b[:])
	return "a_" + hex.EncodeToString(b[:])
}
