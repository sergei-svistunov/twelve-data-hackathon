package alert

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// Reader returns a user's alerts detected at or after since, oldest first.
type Reader interface {
	AlertsSince(ctx context.Context, user string, since time.Time) ([]Alert, error)
}

type Controller struct{ alerts Reader }

func NewController(alerts Reader) *Controller { return &Controller{alerts: alerts} }

func (c *Controller) Register(g *gin.RouterGroup) {
	g.GET("/users/:user_id/alerts", c.list)
}

const TimeLayout = "2006-01-02T15:04:05.000Z"

type dto struct {
	ID          string          `json:"alert_id"`
	RuleID      string          `json:"rule_id"`
	Symbol      string          `json:"symbol"`
	TriggeredAt string          `json:"triggered_at"`
	DetectedAt  string          `json:"detected_at"`
	Values      json.RawMessage `json:"values"`
}

func (c *Controller) list(ctx *gin.Context) {
	since := time.Unix(0, 0)
	if s := ctx.Query("since"); s != "" {
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			ctx.JSON(http.StatusBadRequest, gin.H{"error": "since: must be an RFC 3339 time like 2026-12-12T15:00:00Z"})
			return
		}
		since = t
	}
	alerts, err := c.alerts.AlertsSince(ctx.Request.Context(), ctx.Param("user_id"), since)
	if err != nil {
		_ = ctx.Error(err)
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
		return
	}
	out := make([]dto, len(alerts))
	for i := range alerts {
		a := &alerts[i]
		vals, err := a.ValuesJSON()
		if err != nil {
			_ = ctx.Error(err)
			ctx.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
			return
		}
		out[i] = dto{a.ID, a.RuleID, a.Symbol, a.TriggeredAt.UTC().Format(TimeLayout), a.DetectedAt.UTC().Format(TimeLayout), vals}
	}
	ctx.JSON(http.StatusOK, gin.H{"alerts": out})
}
