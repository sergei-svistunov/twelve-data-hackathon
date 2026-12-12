package alert

import (
	"crypto/rand"
	"encoding/hex"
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
}

func NewID() string {
	var b [8]byte
	rand.Read(b[:])
	return "a_" + hex.EncodeToString(b[:])
}
