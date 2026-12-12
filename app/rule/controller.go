package rule

import (
	"errors"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
)

type Controller struct{ svc *Service }

func NewController(svc *Service) *Controller { return &Controller{svc: svc} }

func (c *Controller) Register(g *gin.RouterGroup) {
	g.POST("/users/:user_id/rules", c.create)
	g.GET("/users/:user_id/rules", c.list)
	g.DELETE("/users/:user_id/rules/:rule_id", c.delete)
}

type ruleDTO struct {
	ID        string   `json:"rule_id"`
	Name      string   `json:"name"`
	Symbols   []string `json:"symbols"`
	Condition any      `json:"condition"`
	Mode      string   `json:"mode"`
	CreatedAt string   `json:"created_at"`
}

func toDTO(r *Rule) ruleDTO {
	return ruleDTO{ID: r.ID, Name: r.Name, Symbols: r.Symbols, Condition: r.Condition, Mode: r.Mode.String(), CreatedAt: r.CreatedAt.UTC().Format("2006-01-02T15:04:05.000Z")}
}

func (c *Controller) create(ctx *gin.Context) {
	body, err := io.ReadAll(io.LimitReader(ctx.Request.Body, 1<<20))
	if err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "cannot read request body"})
		return
	}
	r, err := c.svc.Create(ctx.Request.Context(), ctx.Param("user_id"), body)
	var verr *ValidationError
	switch {
	case errors.As(err, &verr):
		ctx.JSON(http.StatusBadRequest, gin.H{"error": verr.Error()})
	case err != nil:
		_ = ctx.Error(err)
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
	default:
		ctx.JSON(http.StatusCreated, gin.H{"rule_id": r.ID})
	}
}

func (c *Controller) list(ctx *gin.Context) {
	rules, err := c.svc.List(ctx.Request.Context(), ctx.Param("user_id"))
	if err != nil {
		_ = ctx.Error(err)
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
		return
	}
	out := make([]ruleDTO, len(rules))
	for i, r := range rules {
		out[i] = toDTO(r)
	}
	ctx.JSON(http.StatusOK, gin.H{"rules": out})
}

func (c *Controller) delete(ctx *gin.Context) {
	err := c.svc.Delete(ctx.Request.Context(), ctx.Param("user_id"), ctx.Param("rule_id"))
	switch {
	case errors.Is(err, ErrNotFound):
		ctx.JSON(http.StatusNotFound, gin.H{"error": "rule " + ctx.Param("rule_id") + " not found for this user"})
	case err != nil:
		_ = ctx.Error(err)
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
	default:
		ctx.Status(http.StatusNoContent)
	}
}
