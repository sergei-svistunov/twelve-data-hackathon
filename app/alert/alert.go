package alert

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"

	"events/app/platform/sqlite"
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

type Repository struct{ db *sqlite.DB }

func NewRepository(db *sqlite.DB) *Repository { return &Repository{db: db} }

func Insert(ctx context.Context, q sqlite.Querier, a *Alert) error {
	vals, err := json.Marshal(a.Values)
	if err != nil {
		return err
	}
	_, err = q.ExecContext(ctx,
		`INSERT INTO alerts (alert_id, user_id, rule_id, symbol, triggered_at, detected_at, vals) VALUES (?,?,?,?,?,?,?)`,
		a.ID, a.UserID, a.RuleID, a.Symbol, a.TriggeredAt.UnixNano(), a.DetectedAt.UnixNano(), string(vals))
	return err
}

// Since returns the user's alerts detected at or after since, oldest first.
func (r *Repository) Since(ctx context.Context, user string, since time.Time) ([]Alert, error) {
	rows, err := r.db.R.QueryContext(ctx,
		`SELECT alert_id, rule_id, symbol, triggered_at, detected_at, vals FROM alerts
		 WHERE user_id=? AND detected_at>=? ORDER BY detected_at, seq`, user, since.UnixNano())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []Alert{}
	for rows.Next() {
		var a Alert
		var trig, det int64
		var vals string
		if err := rows.Scan(&a.ID, &a.RuleID, &a.Symbol, &trig, &det, &vals); err != nil {
			return nil, err
		}
		a.UserID = user
		a.TriggeredAt, a.DetectedAt = time.Unix(0, trig).UTC(), time.Unix(0, det).UTC()
		_ = json.Unmarshal([]byte(vals), &a.Values)
		out = append(out, a)
	}
	return out, rows.Err()
}
