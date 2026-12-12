package backtest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"events/app/datasource/twelvedata"
	"events/app/rule"
)

type Controller struct{ svc *Service }

func NewController(svc *Service) *Controller { return &Controller{svc: svc} }

func (c *Controller) Register(g *gin.RouterGroup) {
	g.GET("/users/:user_id/rules/:rule_id/backtest", c.run)
}

type alertDTO struct {
	RuleID      string         `json:"rule_id"`
	Symbol      string         `json:"symbol"`
	TriggeredAt string         `json:"triggered_at"`
	Values      map[string]any `json:"values"`
}

func (c *Controller) run(ctx *gin.Context) {
	days := DefaultDays
	if s := ctx.Query("days"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > MaxDays {
			ctx.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("days: must be an integer between 1 and %d (got %q)", MaxDays, s)})
			return
		}
		days = n
	}
	ruleID := ctx.Param("rule_id")
	alerts, err := c.svc.Run(ctx.Request.Context(), ctx.Param("user_id"), ruleID, days)
	var reqErr *RequestError
	switch {
	case errors.Is(err, rule.ErrNotFound):
		ctx.JSON(http.StatusNotFound, gin.H{"error": "rule " + ruleID + " not found for this user"})
	case errors.As(err, &reqErr):
		ctx.JSON(http.StatusBadRequest, gin.H{"error": reqErr.Msg})
	case errors.Is(err, rule.ErrStale):
		ctx.JSON(http.StatusConflict, gin.H{"error": "rule " + ruleID + ": " + rule.ErrStale.Error()})
	case errors.Is(err, twelvedata.ErrRateLimited):
		ctx.Header("Retry-After", strconv.Itoa(secondsToNextMinute(time.Now())))
		ctx.JSON(http.StatusServiceUnavailable, gin.H{"error": "market data rate limit reached, retry shortly"})
	case errors.Is(err, context.Canceled):
		ctx.Status(499)
	case err != nil:
		_ = ctx.Error(err)
		ctx.JSON(http.StatusBadGateway, gin.H{"error": "market data unavailable: " + err.Error()})
	default:
		out := make([]alertDTO, len(alerts))
		for i, a := range alerts {
			out[i] = alertDTO{RuleID: ruleID, Symbol: a.Symbol, TriggeredAt: a.TriggeredAt, Values: a.Values}
		}
		ctx.JSON(http.StatusOK, gin.H{"alerts": out})
	}
}

func secondsToNextMinute(now time.Time) int {
	return 61 - now.Second()
}
