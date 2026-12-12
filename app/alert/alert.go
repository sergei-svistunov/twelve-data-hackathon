package alert

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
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
	// Stored is Values as the store keeps them, JSON. Stores set it instead
	// of Values when reading alerts back, so they are served without decoding.
	Stored json.RawMessage `json:"-"`
}

// ValuesJSON returns the values as JSON: Stored when read from a store.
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
