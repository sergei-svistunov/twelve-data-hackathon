// Package openapi serves the machine-readable description of the API.
package openapi

import (
	_ "embed"
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed openapi.json
var spec []byte

type Controller struct{}

func NewController() *Controller { return &Controller{} }

func (Controller) Register(g *gin.RouterGroup) {
	g.GET("/openapi.json", func(c *gin.Context) {
		c.Data(http.StatusOK, "application/json; charset=utf-8", spec)
	})
}
